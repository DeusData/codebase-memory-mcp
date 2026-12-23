"""Typed scalar endpoints, real MCP discovery and independent replay."""

import itertools
import json
import os
from pathlib import Path
import sys
import tempfile

from test_verify_matrix import call, tools
from test_verify_replay import invoke


PREDICATE = "predicate.i32.v1"
GO_INT = "go.int.i32.v1"
CASES = {
    "pred_c.c": ("c", "f", "_Bool f(int x,int lo,int hi){return x>=lo && x<=hi || x==0;}"),
    "pred_py.py": ("python", "f", "def f(x,lo,hi):\n    return x>=lo and x<=hi or x==0"),
    "pred_rs.rs": ("rust", "f", "fn f(x:i32,lo:i32,hi:i32)->bool { x>=lo && x<=hi || x==0 }"),
    "pred_ts.ts": ("typescript", "f", "function f(x:number,lo:number,hi:number):boolean"
                   "{return x>=lo && x<=hi || x===0;}"),
    "pred_go.go": ("go", "f", "func f(x,lo,hi int32) bool {return x>=lo && x<=hi || x==0}"),
    "pred_int.go": ("go", "inside", "func inside(x,lo,hi int) bool {return x>=lo && x<=hi || x==0}"),
    "max_go.go": ("go", "maximum", "func maximum(a,b int) int {if a>b{return a};return b}"),
}


# The guard has higher precedence for AND than OR. Both nested branches
# and the final return reuse the short-circuit parser's scratch space.
GUARDS = {
    "pred_c.c": "_Bool f(int x,int lo,int hi){if(x<lo || x>hi && x!=0){"
                "if(!(x==0 || lo>hi))return x<lo && x<0;return 0==1;}"
                "return x>=lo && x<=hi || x==0;}",
    "pred_py.py": 'def f(x,lo,hi) -> bool:\n    """Review the interval.\n    No calls."""\n'
                  "    if x<lo or x>hi and x!=0: # grouped by precedence\n"
                  "        if not (x==0 or lo>hi): return x<lo and x<0\n"
                  "        return False\n    return lo<=x<=hi or x==0",
    "pred_rs.rs": "fn f(x:i32,lo:i32,hi:i32)->bool {if x<lo || x>hi && x!=0 {"
                  "if !(x==0 || lo>hi) {return x<lo && x<0;} return false;}"
                  "x>=lo && x<=hi || x==0}",
    "pred_ts.ts": "function f(x:number,lo:number,hi:number):boolean{if(x<lo || x>hi && x!==0){"
                  "if(!(x===0 || lo>hi))return x<lo && x<0;return false;}"
                  "return x>=lo && x<=hi || x===0;}",
    "pred_go.go": "func f(x,lo,hi int32) bool {if x<lo || x>hi && x!=0 {"
                  "if !(x==0 || lo>hi) {return x<lo && x<0};return false};"
                  "return x>=lo && x<=hi || x==0}",
}
GUARDS["pred_int.go"] = GUARDS["pred_go.go"].replace("f(", "inside(").replace("int32", "int")


def guard_rows():
    for file, source in GUARDS.items():
        # Five representatives cover all weak orders of x, lo and hi
        # relative to zero except three distinct values on the same side.
        for x, lo, hi in itertools.product((-2147483648, -1, 0, 1, 2147483647), repeat=3):
            if x < lo or (x > hi and x != 0):
                value = x != 0 and lo <= hi and x < lo and x < 0
            else:
                value = lo <= x <= hi or x == 0
            inputs = dict(x=x, lo=lo, hi=hi)
            for op, want in (("==", "PROVEN"), ("!=", "DISPROVEN")):
                req = dict(model(file), source=source, requires=f"x=={x} && lo=={lo} && hi=={hi}",
                           ensures=f"result {op} {json.dumps(value)}")
                yield file, req, want, inputs, value


def model(file):
    lang, symbol, source = CASES[file]
    numeric = symbol == "maximum"
    return dict(action="check", language=lang, symbol=symbol, source=source,
                requires="true" if numeric else "lo<=x && x<=hi",
                ensures="result>=a" if numeric else "result == true")


def check_result(file, result):
    numeric = file == "max_go.go"
    if (result["profile"] != (GO_INT if numeric else PREDICATE)
            or result["result_type"] != ("int" if numeric else "boolean")
            or result["input_domain"] != "signed i32" or not result["assumption"]):
        raise AssertionError(("result type or domain", file, result))
    if file in ("max_go.go", "pred_int.go") and "No claim for wider inputs" not in result["assumption"]:
        raise AssertionError("missing machine-int restriction")
    if file == "pred_c.c" and "two's-complement" not in result["assumption"]:
        raise AssertionError("unspecified C input domain")


def refused(out, status):
    if out.get("status") != status or out["verdict"] != "UNKNOWN" or "certificate" in out:
        raise AssertionError((status, out))


def rows():
    values = (-2147483648, 0, 2147483647)
    for file in CASES:
        numeric = file == "max_go.go"
        names = ("a", "b") if numeric else ("x", "lo", "hi")
        for inputs in itertools.product(values, repeat=len(names)):
            if numeric:
                value = max(inputs)
            else:
                x, lo, hi = inputs
                value = lo <= x <= hi or x == 0
            premise = " && ".join(f"{name}=={n}" for name, n in zip(names, inputs))
            for op, want in (("==", "PROVEN"), ("!=", "DISPROVEN")):
                req = dict(model(file), requires=premise, ensures=f"result {op} {json.dumps(value)}")
                yield file, req, want, dict(zip(names, inputs)), value


def python_negation_rows():
    values = (-2147483648, -1, 0, 1, 2, 2147483647)
    for x, y in itertools.product(values, repeat=2):
        for body, value in (
            ("return not x or x > y", not x or x > y),
            ("return not 0 < x <= y or x == 2", not 0 < x <= y or x == 2),
            ("if not x and y >= 0: return True\n    return not x > y", (not x and y >= 0) or not x > y),
        ):
            for op, want in (("==", "PROVEN"), ("!=", "DISPROVEN")):
                req = dict(model("pred_py.py"), source="def f(x,y):\n    " + body,
                           requires=f"x=={x} && y=={y}", ensures=f"result {op} {json.dumps(value)}")
                yield "pred_py.py", req, want, dict(x=x, y=y), value


def matrix(producer, verifier, samples=rows):
    cases = list(samples())
    requests = [item[1] for item in cases]
    results = call(producer, requests)
    if results != call(producer, requests[::-1], "core")[::-1]:
        raise AssertionError("Core or ordering changed verdicts")
    replay = []
    for (file, req, want, inputs, value), out in zip(cases, results):
        if out["verdict"] != want:
            raise AssertionError((file, inputs, want, out))
        check_result(file, out)
        if want == "DISPROVEN":
            w = out["witness"]
            if w["inputs"] != inputs or type(w["result"]) is not type(value) or w["result"] != value:
                raise AssertionError(("witness", file, value, w))
        evidence = dict(req, action="replay", certificate=out["certificate"])
        replay.extend([evidence, dict(evidence, certificate=out["certificate"][:-1] + "!")])
    checked = call(verifier, replay)
    for out, proof, edited in zip(results, checked[::2], checked[1::2]):
        if not proof.get("replay") or any(out.get(k) != proof.get(k) for k in
                ("binding", "verdict", "profile", "result_type", "input_domain", "assumption", "witness")):
            raise AssertionError(("typed replay", out, proof))
        if "witness" in proof and proof["result_type"] == "boolean" and type(proof["witness"]["result"]) is not bool:
            raise AssertionError("numeric Boolean witness on replay")
        refused(edited, "invalid_evidence")
    print(len(results), "typed claims, reversed Core parity, replays and edited evidence checked")


def inspect_profiles(root, producer, verifier):
    reqs = [model(file) for file in CASES]
    results = call(producer, reqs)
    for file, req, out in zip(CASES, reqs, results):
        if out["verdict"] != "PROVEN" or invoke(producer, root / "p", root / "db", req) != out:
            raise AssertionError(("CLI mismatch", file, out))
        detail = invoke(verifier, root / "v", root / "db",
                        dict(req, action="explain", certificate=out["certificate"]))
        check_result(file, detail)
        leaves = [b["value"] for b in detail["blocks"] if b["kind"] == "return"]
        if file != "max_go.go" and (not leaves or any(type(v) is not bool for v in leaves)
                                   or "return_range" in detail.get("analysis", {})):
            raise AssertionError(("numeric predicate explanation", detail))
    predicate = model("pred_py.py")
    bad = [dict(predicate, ensures=post) for post in
           ("result == 0", "result != 1", "result == true false", "result > false", "result == True")]
    bad.append(dict(model("max_go.go"), ensures="result == true"))
    bad.append(dict(model("max_go.go"), requires="a > 2147483648"))
    for result in call(producer, bad):
        refused(result, "input_error")
    limit = dict(model("pred_int.go"), requires="true",
                 source="func inside(x int) bool {return " + " && ".join(["x>0"] * 33) + "}")
    refused(call(producer, [limit])[0], "budget_exhausted")


def check_comment_lines(root, producer, verifier):
    source = ("export function before(x:number):boolean {\r\n"
              "    // signed positions\r\n"
              "    // return true;\r\n"
              "    return !(x >= 0);\r\n}\r\n")
    project = root / "positions"
    project.mkdir()
    file = project / "position.ts"
    file.write_bytes(source.encode())
    cache = root / "positions-db"
    invoke(producer, root / "p", cache, dict(repo_path=str(project), name=project.name,
                                             mode="full"), command="index_repository")
    query = dict(project=project.name, format="json", suggest_verify=True)
    page, = tools(producer, [("search_graph", dict(query, name_pattern="^before$"))], cache=cache)
    group, = page["groups"]
    snippet, = tools(producer, [("get_code_snippet", dict(
        query, qualified_name=group["qn_prefix"] + ".before"))], cache=cache)
    indexed = snippet["verification"]["request"]
    inline = dict(action="check", language="typescript", source=source, symbol="before")
    for model_request in (inline, indexed):
        requests = [dict(model_request, requires=pre, ensures="result == true")
                    for pre in ("x<0", "true")]
        results = tools(producer, [("verify", q) for q in requests], cache=cache)
        if [r["verdict"] for r in results] != ["PROVEN", "DISPROVEN"]:
            raise AssertionError(("TypeScript comment lines", results))
        witness = results[1]["witness"]
        if witness["result"] is not False or witness["inputs"]["x"] < 0 or witness["line"] != 4:
            raise AssertionError(("wrong position or line", witness))
        replay = [("verify", dict(q, action="replay", certificate=r["certificate"]))
                  for q, r in zip(requests, results)]
        for result, proof in zip(results, tools(verifier, replay, cache=cache), strict=True):
            if not proof.get("replay") or any(result.get(k) != proof.get(k)
                                             for k in ("witness", "verdict", "binding")):
                raise AssertionError("comment replay")
        changed = source.replace("signed positions", "other comment")
        if model_request is inline:
            replay = [(name, dict(q, source=changed)) for name, q in replay]
        else:
            file.write_bytes(changed.encode())
        for stale in tools(verifier, replay, cache=cache):
            refused(stale, "stale")


def check_documentation(producer, verifier):
    body = ("def f(x: int) -> bool: # only exact integers\r\n"
            "    '''First line.\r\n    return False # documentation\r\n    '''\r\n"
            "    # Preserve the source line.\r\n    return x > 0 # predicate")
    req = dict(action="check", language="python", symbol="f", source=body, ensures="result==true")
    out, = call(producer, [req])
    if out["verdict"] != "DISPROVEN" or out["witness"]["line"] != 6:
        raise AssertionError(("documented function witness", out))
    replay = dict(req, action="replay", certificate=out["certificate"])
    valid, doc, comment = call(verifier, [replay,
        dict(replay, source=body.replace("First", "Other")),
        dict(replay, source=body.replace("predicate", "condition"))])
    if not valid.get("replay") or valid["witness"] != out["witness"]:
        raise AssertionError(("documented function replay", valid))
    refused(doc, "stale")
    refused(comment, "stale")
    guard = " or ".join(["x==0"] * 33)
    over = dict(req, source=f"def f(x):\n    if {guard}: return True\n    return False")
    refused(call(producer, [over])[0], "budget_exhausted")
    long_chain = "<=".join(["x"] * 34)
    refused(call(producer, [dict(req, source=f"def f(x): return {long_chain}")])[0],
            "budget_exhausted")


def check_branch_offsets(producer, verifier):
    # Both arms have a compound return. Their successors must be rebased
    # independently, including the short-circuit exits of a negated group.
    req = dict(model("pred_py.py"), source=(
        "def f(x,lo,hi) -> bool:\n"
        "    if x < 0: return not (x < lo or x > hi)\n"
        "    return x >= lo and x <= hi"))
    claims = [dict(req, requires=pre, ensures=post) for pre, post in (
        ("lo<=x && x<=hi", "result == true"), ("x>hi", "result == false"),
        ("x<lo", "result != true"), ("true", "result != false"))]
    outputs = call(producer, claims)
    if [r["verdict"] for r in outputs] != ["PROVEN"] * 3 + ["DISPROVEN"]:
        raise AssertionError(("compound branches", outputs))
    replay = [dict(q, action="replay", certificate=r["certificate"]) for q, r in zip(claims, outputs)]
    for out, proof in zip(outputs, call(verifier, replay)):
        if not proof.get("replay") or proof["verdict"] != out["verdict"]:
            raise AssertionError(("branch replay", proof))


def drift(producer, verifier):
    def manifest(name, req):
        return json.dumps(dict(run=name, claims=[
            dict(id="provider", request=req),
            dict(id="dependent", request=model("pred_rs.rs"), depends_on=["provider"])]))

    for file in ("pred_int.go", "max_go.go"):
        machine = model(file)
        fixed = dict(machine, source=machine["source"].replace(" int", " int32"))
        for old, new in ((machine, fixed), (fixed, machine)):
            previous, comparison, ledger = call(producer, [
                old, dict(new, action="compare", base_source=old["source"]),
                dict(action="compare", base_manifest=manifest("before", old),
                     manifest=manifest("after", new))])
            if comparison["change"] != "profile_changed" or comparison["candidate"]["verdict"] != "PROVEN":
                raise AssertionError(("source comparison", comparison))
            claims = {r["id"]: r for r in ledger["claims"]}
            if (claims["provider"]["change"] != "assumption_drift" or claims["provider"]["eligible"]
                    or claims["dependent"]["change"] != "dependency_blocked"
                    or claims["dependent"]["root_blocker"] != "provider"):
                raise AssertionError(("domain drift", ledger))
            stale = dict(new, action="replay", certificate=previous["certificate"])
            refused(call(verifier, [stale])[0], "stale")
    print("Go int and int32 drift in both directions for Boolean and numeric results")


def indexed(root, producer, verifier, guards=False):
    repo, cache = (root / "guards", root / "guard-db") if guards else (root / "models", root / "db")
    repo.mkdir()
    files = GUARDS if guards else CASES
    for file in files:
        lang, _, source = CASES[file]
        if guards:
            source = GUARDS[file]
        prefix = "package sample\n" if lang == "go" else ""
        (repo / file).write_text(prefix + source + "\n", encoding="utf-8")
    invoke(producer, root / "p", cache, dict(repo_path=str(repo), name=repo.name,
                                             mode="full"), command="index_repository")
    query = dict(project=repo.name, format="json", suggest_verify=True)
    page, status = tools(producer, [("search_graph", dict(query, name_pattern="^(f|inside|maximum)$")),
                                    ("index_status", query)], cache=cache)
    symbols = [(g["file"], g["qn_prefix"] + "." + row[0])
               for g in page["groups"] for row in g["rows"] if row[0] in ("f", "inside", "maximum")]
    if sorted(file for file, _ in symbols) != sorted(files):
        raise AssertionError(("missing indexed functions", symbols))
    snippets = tools(producer, [("get_code_snippet", dict(query, qualified_name=qn))
                                for _, qn in symbols], cache=cache)
    requests = []
    for (file, qn), snippet in zip(symbols, snippets):
        req = snippet["verification"]["request"]
        fixture = model(file)
        if (req["file"] != file or req["qualified_name"] != qn or req["language"] != fixture["language"]
                or req["symbol"] != fixture["symbol"] or req["expected_generation"] != status["store_generation"]):
            raise AssertionError(("wrong indexed subject", file, req))
        requests.append(("verify", dict(req, requires=fixture["requires"], ensures=fixture["ensures"])))
    results = tools(producer, requests, cache=cache)
    replay = []
    for (_, req), result in zip(requests, results):
        check_result(req["file"], result)
        if result["verdict"] != "PROVEN" or result["subject"] != "model":
            raise AssertionError(("indexed subject", req, result))
        replay.append(("verify", dict(req, action="replay", certificate=result["certificate"])))
    for out, proof in zip(results, tools(verifier, replay, cache=cache)):
        if not proof.get("replay") or proof["binding"] != out["binding"] or proof["verdict"] != "PROVEN":
            raise AssertionError(("indexed replay", proof))
    for file in files:
        path = repo / file
        path.write_text(path.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    for result in tools(verifier, replay, cache=cache):
        refused(result, "stale")
    print(len(results), "indexed typed functions checked, replayed and invalidated")


if __name__ == "__main__":
    p, v = (Path(arg).resolve() for arg in sys.argv[1:])
    matrix(p, v)
    matrix(p, v, guard_rows)
    matrix(p, v, python_negation_rows)
    check_documentation(p, v)
    check_branch_offsets(p, v)
    drift(p, v)
    with tempfile.TemporaryDirectory(prefix="types-", dir="/tmp" if os.name == "posix" else None) as d:
        inspect_profiles(Path(d).resolve(), p, v)
        indexed(Path(d).resolve(), p, v)
        indexed(Path(d).resolve(), p, v, guards=True)
        check_comment_lines(Path(d).resolve(), p, v)
