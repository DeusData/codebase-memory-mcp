"""Independent order oracle and binding controls for the optional standard calls."""

import itertools
import json
import os
from pathlib import Path
import sys
import tempfile

from test_verify_matrix import call, tools
from test_verify_replay import invoke


OPT = "minmax.v1"
CASES = {
    "python": "def f(x,lo,hi): return max(lo,min(x,hi))",
    "typescript": "function f(x:number,lo:number,hi:number){return Math.min(hi,Math.max(x,lo));}",
    "rust": "fn f(x:i32,lo:i32,hi:i32)->i32 { x.clamp(lo,hi) }",
}


def claim(lang):
    return dict(action="check", language=lang, symbol="f", source=CASES[lang],
                requires="lo <= hi", ensures="result <= hi", assume_stdlib=OPT)


def refused(result, status):
    if (result["verdict"] != "UNKNOWN" or "certificate" in result or not result.get("reason")
            or result["status"] != status):
        raise AssertionError((status, result))


def check_order(producer, verifier, lang):
    # Three values realize every weak ordering, including reversed bounds.
    # Rust must not acquire a witness from the panicking partition.
    tests = []
    for x, lo, hi in itertools.product((-2147483648, 0, 2147483647), repeat=3):
        value = max(lo, min(x, hi)) if lang == "python" else min(hi, max(x, lo))
        pre = f"x == {x} && lo == {lo} && hi == {hi}"
        panic = lang == "rust" and lo > hi
        if lang == "rust" and not panic:
            pre += " && hi >= lo"
        for op in ("==", "!="):
            req = dict(claim(lang), requires=pre, ensures=f"result {op} {value}")
            want = "UNKNOWN" if panic else "PROVEN" if op == "==" else "DISPROVEN"
            tests.append((req, want, value, dict(x=x, lo=lo, hi=hi)))
    outputs = call(producer, [t[0] for t in tests])
    replay, originals = [], []
    for (req, want, value, inputs), out in zip(tests, outputs):
        if out["verdict"] != want:
            raise AssertionError((req, want, out))
        if want == "UNKNOWN":
            refused(out, "definedness_unknown")
            continue
        if (out["profile"] != "stdlib.i32.v1" or out["assume_stdlib"] != OPT
                or "resolves" not in out["assumption"]):
            raise AssertionError(("missing standard binding", out))
        if want == "DISPROVEN":
            w = out["witness"]
            if w["inputs"] != inputs or w["result"] != value:
                raise AssertionError(("infeasible witness", req, w))
        evidence = dict(req, action="replay", certificate=out["certificate"])
        replay.extend([evidence, dict(evidence, certificate=out["certificate"][:-1] + "!")])
        originals.append(out)
    results = call(verifier, replay)
    for out, accepted, edited in zip(originals, results[::2], results[1::2]):
        if not accepted.get("replay") or any(accepted.get(k) != out.get(k) for k in
                ("binding", "verdict", "assumption", "assume_stdlib", "witness")):
            raise AssertionError(("replay mismatch", out, accepted))
        refused(edited, "invalid_evidence")
    print(lang, len(originals), "replayed and rejected edits,", len(tests)-len(originals), "open")


def check_shifted(producer, verifier):
    limits = (-2147483648, 2147483647)
    cases = []
    for lang, name, delta, swap in itertools.product(
            ("python", "typescript"), ("min", "max"), (-1, 1), (False, True)):
        args = ["x - 1" if delta < 0 else "x + 1", "0"]
        if swap:
            args.reverse()
        expr = f"{name}({', '.join(args)})"
        source = (f"def f(x): return {expr}" if lang == "python" else
                  f"function f(x:number):number {{return Math.{expr};}}")
        for x in (*limits, -2, -1, 0, 1, 2):
            value = (min if name == "min" else max)(x + delta, 0)
            valid = limits[0] <= value <= limits[1]
            for op in ("==", "!="):
                req = dict(claim(lang), source=source, requires=f"x == {x}",
                           ensures=f"result {op} {value if valid else 0}")
                cases.append((req, x, value, valid, op))
    replay, originals = [], []
    results = call(producer, [row[0] for row in cases])
    for (req, x, value, valid, op), out in zip(cases, results, strict=True):
        if not valid:
            refused(out, "definedness_unknown")
            continue
        if out["verdict"] != ("PROVEN" if op == "==" else "DISPROVEN"):
            raise AssertionError(("shifted result", req, out))
        if op == "!=" and (out["witness"]["inputs"] != {"x": x}
                          or out["witness"]["result"] != value):
            raise AssertionError(("shifted witness", req, out))
        proof = dict(req, action="replay", certificate=out["certificate"])
        replay.extend((proof, dict(proof, source=req["source"].replace(" 1", " 0"))))
        originals.append(out)
    results = call(verifier, replay)
    for out, proof, edited in zip(originals, results[::2], results[1::2], strict=True):
        if not proof.get("replay") or any(proof.get(k) != out.get(k) for k in
                ("binding", "verdict", "assumption", "assume_stdlib", "witness")):
            raise AssertionError(("shifted replay", out, proof))
        refused(edited, "stale")
    print(len(originals), "shifted selections replayed,", len(cases) - len(originals),
          "selected out-of-range results refused")


def check_binding(root, producer, verifier):
    for lang in CASES:
        req = claim(lang)
        plain = dict(req)
        del plain["assume_stdlib"]
        result = invoke(producer, root / "p", root / "db", req)
        if result != call(producer, [req], "core")[0] or result["verdict"] != "PROVEN":
            raise AssertionError(("CLI and Core disagree", lang))
        refused(invoke(producer, root / "p", root / "db", plain, 2), "unsupported")
        for action in ("replay", "explain"):
            check = dict(req, action=action, certificate=result["certificate"])
            accepted, dropped, changed = call(verifier, [
                check, dict(plain, action=action, certificate=result["certificate"]),
                dict(check, assume_stdlib="minmax.v2")])
            if (not accepted.get("replay") or accepted["assumption"] != result["assumption"]
                    or (action == "explain" and not accepted.get("blocks"))):
                raise AssertionError(("missing replay detail", accepted))
            refused(dropped, "stale")
            refused(changed, "input_error")
    legacy = dict(action="check", symbol="f", language="python",
                  source="def f(x): return x", ensures="result == x")
    old, = call(producer, [legacy])
    replay = dict(legacy, action="replay", certificate=old["certificate"])
    unchanged, changed = call(verifier, [replay, dict(replay, assume_stdlib=OPT)])
    if not unchanged.get("replay") or "assume_stdlib" in unchanged:
        raise AssertionError("ordinary scalar replay changed")
    refused(changed, "stale")
    bad = [dict(claim("python"), symbol="min", source="def min(x,lo,hi): return min(x,hi)"),
           dict(claim("typescript"), symbol="Math",
                source=CASES["typescript"].replace("function f", "function Math"))]
    for out in call(producer, bad):
        refused(out, "unsupported")


def check_indexed(root, producer, verifier):
    repo, cache = root / "models", root / "db"
    repo.mkdir()
    files = {"case_py.py": "python", "case_ts.ts": "typescript", "case_rs.rs": "rust"}
    for file, lang in files.items():
        (repo / file).write_text(CASES[lang] + "\n", encoding="utf-8")
    invoke(producer, root / "p", cache, dict(repo_path=str(repo), name=repo.name,
                                             mode="full"), command="index_repository")
    query = dict(project=repo.name, format="json", suggest_verify=True)
    page, status = tools(producer, [("search_graph", dict(query, name_pattern="^f$")),
                                    ("index_status", query)], cache=cache)
    symbols = [(g["file"], g["qn_prefix"] + "." + row[0])
               for g in page["groups"] for row in g["rows"] if row[0] == "f"]
    if sorted(file for file, _ in symbols) != sorted(files):
        raise AssertionError(("missing indexed functions", symbols))
    snippets = tools(producer, [("get_code_snippet", dict(query, qualified_name=qn))
                                for _, qn in symbols], cache=cache)
    plain = []
    for (file, qn), snippet in zip(symbols, snippets):
        req = snippet["verification"]["request"]
        if ("assume_stdlib" in req or req["file"] != file or req["language"] != files[file]
                or req["qualified_name"] != qn or req["expected_generation"] != status["store_generation"]):
            raise AssertionError(("unchecked suggestion", req))
        plain.append(dict(req, requires="lo <= hi", ensures="result <= hi"))
    for out in tools(producer, [("verify", q) for q in plain], cache=cache):
        refused(out, "unsupported")
    opted = [dict(q, assume_stdlib=OPT) for q in plain]
    outputs = tools(producer, [("verify", q) for q in opted], cache=cache)
    replay = []
    for req, out in zip(opted, outputs):
        if (out["verdict"] != "PROVEN" or out["subject"] != "model"
                or out["store_generation"] != req["expected_generation"]):
            raise AssertionError(("indexed model", req, out))
        replay.append(("verify", dict(req, action="replay", certificate=out["certificate"])))
    for out, proof in zip(outputs, tools(verifier, replay, cache=cache)):
        if not proof.get("replay") or proof["binding"] != out["binding"] or proof["assume_stdlib"] != OPT:
            raise AssertionError(("indexed replay", proof))
    for file, lang in files.items():
        (repo / file).write_text(CASES[lang] + "\n\n", encoding="utf-8")
    for out in tools(verifier, replay, cache=cache):
        refused(out, "stale")
    print("Three indexed models checked with and without opt-in, replayed and invalidated")


def check_examples(producer, verifier):
    py, ts, rs = map(claim, ("python", "typescript", "rust"))
    cases = [
        (dict(py, requires="true"), "DISPROVEN"),
        (dict(ts, requires="true", ensures="result >= lo"), "DISPROVEN"),
        (dict(rs, requires="true"), "definedness_unknown"),
        (dict(action="check", symbol="f", language="python",
              source="def f(x): return min(x,0)", ensures="result <= 0"), "unsupported"),
        (dict(rs, requires="hi >= lo"), "PROVEN"),
        (dict(ts, source="function f(x:number,lo:number,hi:number){return Math.max(Math.min(x,hi),lo);}",
              ensures="result == x"), "DISPROVEN"),
        (dict(py, source="def f(x,lo,hi,min): return max(lo,min(x,hi))"), "unsupported"),
    ]
    replay = []
    for (req, want), out in zip(cases, call(producer, [q for q, _ in cases])):
        if want in ("unsupported", "definedness_unknown"):
            refused(out, want)
        elif out["verdict"] != want:
            raise AssertionError(("example verdict", req, want, out))
        else:
            replay.append(dict(req, action="replay", certificate=out["certificate"]))
    for out in call(verifier, replay):
        if not out.get("replay"):
            raise AssertionError(("example replay", out))
    print("Seven language examples checked, four decisive results replayed")


def check_policy(producer):
    def manifest(name, enabled):
        req = claim("python")
        if not enabled:
            del req["assume_stdlib"]
        dependent = dict(action="check", language="python", symbol="g",
                         source="def g(x): return x", ensures="result == x")
        return json.dumps(dict(run=name, overlay=True, claims=[
            dict(id="bound", request=req), dict(id="caller", request=dependent, depends_on=["bound"])]))

    for enabled in (False, True):
        pair = dict(action="compare", base_manifest=manifest("base", enabled),
                    manifest=manifest("next", not enabled), claim_id="bound")
        result, = call(producer, [pair])
        rows = {r["id"]: r for r in result["claims"]}
        if (rows["bound"]["change"] != "policy_drift" or rows["bound"]["eligible"]
                or rows["caller"]["change"] != "dependency_blocked" or result["replayed"]
                or rows["caller"]["root_blocker"] != "bound"):
            raise AssertionError(("standard assumption drift", result))
        if not enabled and result["detail"]["result"].get("assume_stdlib") != OPT:
            raise AssertionError("manifest detail omitted assumption")


if __name__ == "__main__":
    p, v = (Path(arg).resolve() for arg in sys.argv[1:])
    for language in CASES:
        check_order(p, v, language)
    with tempfile.TemporaryDirectory(prefix="std-", dir="/tmp" if os.name == "posix" else None) as d:
        check_binding(Path(d).resolve(), p, v)
        check_indexed(Path(d).resolve(), p, v)
    check_shifted(p, v)
    check_examples(p, v)
    check_policy(p)
    print("Explicit assumptions, legacy replay and policy drift checked")
