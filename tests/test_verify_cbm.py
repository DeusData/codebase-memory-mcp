"""Replay checks over CBM source copies and explicit policy models in a private index."""

import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

from test_verify_matrix import tools
from test_verify_replay import invoke


SRC = Path(__file__).resolve().parents[1] / "src"


def exercise(root, producer, verifier):
    repo = root / "models"
    repo.mkdir()
    cache = root / "db"

    def index():
        invoke(producer, root / "p", cache, dict(repo_path=str(repo), name=project, mode="full"),
               command="index_repository")
        # Use an explicit alias for discovery, then the actual qualified names.
        page, = tools(producer, [("search_graph", dict(project=project, format="json",
                                 name_pattern="^(cbm_mcp_bounded_depth|clamp_mcp_depth|cbm_fopen|fopen)$"))],
                      cache=cache)
        return {row[0]: g["qn_prefix"] + "." + row[0] for g in page.get("groups", [])
                for row in g["rows"]}

    def check(request, verdict):
        code = {"PROVEN": 0, "DISPROVEN": 1, "UNKNOWN": 2}[verdict]
        result = invoke(producer, root / "p", cache, dict(request, action="check"), code)
        if result["verdict"] != verdict:
            raise AssertionError((request, result["reason"]))
        if code == 2:
            if "certificate" in result or not result.get("reason"):
                raise AssertionError("unavailable coverage certified")
            return result
        replay = dict(request, action="replay", certificate=result["certificate"])
        checked = invoke(verifier, root / "v", cache, replay, code)
        if not checked.get("replay") or any(checked.get(k) != result.get(k) for k in
                                             ("binding", "verdict", "witness", "path")):
            raise AssertionError(("replay mismatch", request))
        return result

    project = "cbm_cases"
    (repo / "mcp.c").write_bytes((SRC / "mcp/mcp.c").read_bytes())
    depth = repo / "depth.c"
    depth.write_bytes((SRC / "mcp/depth.c").read_bytes())
    (repo / "compat_fs.c").write_bytes((SRC / "foundation/compat_fs.c").read_bytes())
    names = index()
    if "cbm_mcp_bounded_depth" not in names:
        raise AssertionError("missing indexed sampled-cap decision")
    scalar = dict(project=project, file="depth.c", language="c", symbol="cbm_mcp_bounded_depth",
                  qualified_name=names["cbm_mcp_bounded_depth"], ensures="result <= cap")
    proof = check(scalar, "PROVEN")
    digest = hashlib.sha256(depth.read_bytes()).hexdigest()
    if proof["subject"] != "model" or proof["file_digest"] != digest:
        raise AssertionError("proof must identify the isolated model and complete file")
    check(dict(scalar, ensures="result <= depth"), "PROVEN")
    check(dict(scalar, requires="depth <= cap", ensures="result == depth"), "PROVEN")
    check(dict(scalar, requires="depth > cap", ensures="result == cap"), "PROVEN")
    check(dict(scalar, requires="depth >= 0 && cap > 0", ensures="result >= 0"), "PROVEN")
    negative = check(dict(scalar, requires="cap > 0", ensures="result >= 0"), "DISPROVEN")
    w = negative["witness"]
    if not (w["inputs"]["depth"] == w["result"] < 0 < w["inputs"]["cap"]):
        raise AssertionError("counterexample must expose an unchecked negative request")
    # Keep the effects and calls in the wrapper visible. No scalar theorem about them.
    wrapper = names["clamp_mcp_depth"]
    unknown = check(dict(scalar, file="mcp.c", symbol="clamp_mcp_depth", qualified_name=wrapper,
                         ensures="result <= depth"), "UNKNOWN")
    if unknown["status"] not in ("unavailable", "unsupported"):
        raise AssertionError("review wrapper coverage")
    graph = dict(project=project, edge_type="CALLS")
    for caller in ("handle_trace_call_path", "handle_detect_changes"):
        start = wrapper.rsplit(".", 1)[0] + "." + caller
        path = check(dict(graph, rule="no_path", to=names["cbm_mcp_bounded_depth"],
                          **{"from": start}), "DISPROVEN")
        if path["path"] != [start, wrapper, names["cbm_mcp_bounded_depth"]]:
            raise AssertionError(("unexpected consumer path", path["path"]))
    check(dict(graph, rule="direct", via=wrapper, to=names["cbm_mcp_bounded_depth"]), "PROVEN")
    original = depth.read_bytes()
    if original.count(b"depth > cap ? cap : depth") != 1:
        raise AssertionError("review the sampled-cap mutation")
    depth.write_bytes(original.replace(b"depth > cap ? cap : depth", b"depth >= cap ? cap : depth"))
    index()
    check(scalar, "PROVEN")
    depth.write_bytes(original.replace(b"depth > cap ? cap : depth", b"depth"))
    index()
    stale = invoke(verifier, root / "v", cache, dict(scalar, action="replay",
                   certificate=proof["certificate"]), 2)
    if stale.get("status") != "stale" or "certificate" in stale:
        raise AssertionError("old cap evidence accepted after bypass")
    bad = check(scalar, "DISPROVEN")["witness"]
    if not bad["result"] == bad["inputs"]["depth"] > bad["inputs"]["cap"]:
        raise AssertionError("invalid cap bypass witness")
    depth.write_bytes(original)
    index()
    check(scalar, "PROVEN")
    print("Sampled cap, consumers, negative input, equivalent edit, bypass and restoration checked")

    # The external libc declaration is absent in this restricted project.
    # Supply the real interposer as a represented endpoint for a separate graph check.
    if "fopen" in names:
        raise AssertionError("review newly represented libc target")
    raw = names["cbm_fopen"].rsplit(".", 1)[0] + ".fopen"
    missing = check(dict(graph, rule="direct", via=names["cbm_fopen"], to=raw), "UNKNOWN")
    if missing["status"] != "unavailable":
        raise AssertionError("missing external target was not reported")
    (repo / "interpose.c").write_bytes((SRC / "foundation/mem_override_libc.c").read_bytes())
    names = index()
    rule = dict(graph, rule="direct", via=names["cbm_fopen"], to=names["fopen"])
    check(rule, "PROVEN")
    # Duplicate the Unix implementation under an unapproved name.
    source = (repo / "compat_fs.c").read_text(encoding="utf-8")
    start = source.rindex("FILE *cbm_fopen(")
    unix = source[start:source.index("\n}", start) + 2]
    (repo / "bypass.c").write_text(unix.replace("cbm_fopen", "bypass"), encoding="utf-8")
    index()
    violation = check(rule, "DISPROVEN")
    if not violation["path"][0].endswith(".bypass.bypass") or violation["path"][1] != names["fopen"]:
        raise AssertionError(("wrong wrapper violation", violation["path"]))
    print("Scoped file policy distinguished absent target, represented Unix call and bypass")

    # A finite single-threaded model. No claim about runtime aliases or worker scheduling.
    states = ["created", "registering", "finalized", "read_only", "destroyed"]
    transitions = [["created", "insert", "registering"], ["registering", "insert", "registering"],
                   ["registering", "finalize", "finalized"], ["finalized", "publish", "read_only"],
                   ["read_only", "lookup", "read_only"], ["read_only", "destroy", "destroyed"]]
    objects = ["a", "b"]
    events = [(obj, event) for event in ("insert", "finalize", "publish", "lookup", "destroy")
              for obj in objects]

    def registry(sequence, verdict):
        blocks = [dict(object=obj, event=event, next=[i+1] if i+1 < len(sequence) else [])
                  for i, (obj, event) in enumerate(sequence)]
        model = dict(objects=objects, states=states, initial="created", accept=["destroyed"],
                     transitions=transitions, blocks=blocks)
        return check(dict(protocol=json.dumps(model)), verdict)

    registry(events, "PROVEN")
    for pos, event, state in [(3, "lookup", "registering"), (7, "insert", "read_only"),
                              (9, "lookup", "destroyed")]:
        sequence = events.copy()
        sequence.insert(pos, ("b" if pos != 9 else "a", event))
        fault = registry(sequence, "DISPROVEN")["witness"]
        if (fault["object"], fault["event"], fault["state"], fault["block"]) != (
                sequence[pos][0], event, state, pos):
            raise AssertionError(("wrong lifecycle witness", fault))
    print("Two registries, early lookup, mutation after publication and use after destruction")


def application_contracts(root, producer, verifier):
    """Use complete production files, keeping all edits inside the private index."""
    repo, cache = root / "application", root / "application-db"
    repo.mkdir()
    ui = SRC.parent / "graph-ui/src"
    files = [SRC / "store/architecture_projection.c", ui / "core/positions.ts",
             ui / "ui/tooltip/tooltip-model.ts"]
    for path in files:
        (repo / path.name).write_bytes(path.read_bytes())

    def discover():
        invoke(producer, root / "app-run", cache, dict(
            name=repo.name, repo_path=str(repo), mode="full"), command="index_repository")
        query = dict(project=repo.name, format="json", suggest_verify=True)
        page, status = tools(producer, [
            ("search_graph", dict(query, name_pattern="^(ap_bound|toEditorLine|toGraphLine|clamp)$")),
            ("index_status", query)], cache=cache)
        symbols = [(group["file"], group["qn_prefix"] + "." + row[0])
                   for group in page["groups"] for row in group["rows"]]
        if len(symbols) != 4 or page.get("has_more"):
            raise AssertionError(("review production symbol selection", symbols))
        snippets = tools(producer, [("get_code_snippet", dict(query, qualified_name=qn))
                                    for _, qn in symbols], cache=cache)
        coverage, = tools(producer, [("check_index_coverage", dict(
            project=repo.name, paths=[path.name for path in files], format="json"))], cache=cache)
        gaps = {row["path"]: row["status"] != "no_recorded_issue" for row in coverage["paths"]}
        requests = {}
        for (file, qn), snippet in zip(symbols, snippets, strict=True):
            req = snippet["verification"]["request"]
            if (req["file"] != file or req["qualified_name"] != qn or "assume_stdlib" in req
                    or req["expected_generation"] != status["store_generation"]):
                raise AssertionError(("wrong suggested binding", file))
            if not snippet["content_verified"] or (file == "positions.ts" and gaps[file]):
                raise AssertionError(("missing application coverage", file))
            requests[req["symbol"]] = (req, snippet["source"] if gaps[file] else None)
        return requests

    def check(binary, requests):
        return tools(binary, [("verify", q) for q in requests], cache=cache)

    subjects = discover()
    cases = [
        ("ap_bound", "fallback<=ceiling", "result<=ceiling"),
        ("ap_bound", "requested<=0", "result==fallback"),
        ("ap_bound", "requested>0 && requested<=ceiling", "result==requested"),
        ("toGraphLine", "editorLine>=0 && editorLine<2147483647", "result>editorLine"),
        ("clamp", "low<=high", "result<=high"),
        ("clamp", "low<=high", "result>=low"),
        ("toEditorLine", "true", "result>=0"),
        ("toEditorLine", "graphLine<=1", "result==0"),
        ("toEditorLine", "graphLine>1", "result<graphLine"),
        ("toEditorLine", "graphLine==1", "result==0"),
    ]
    requests, blocked = [], []
    for symbol, pre, post in cases:
        model, standalone = subjects[symbol]
        req = dict(model, requires=pre, ensures=post)
        if symbol in ("toEditorLine", "clamp"):
            req["assume_stdlib"] = "minmax.v1"
        if standalone is not None:
            # Unrelated macro parse gaps or unresolved calls block the file.
            # Check its exact snippet independently, without a model binding.
            blocked.append(req)
            req = {key: req[key] for key in ("action", "symbol", "language", "requires",
                                               "ensures", "assume_stdlib") if key in req}
            req["source"] = standalone
        requests.append(req)
    if blocked:
        for out in check(producer, blocked):
            if out["verdict"] != "UNKNOWN" or out["status"] != "unavailable" or "certificate" in out:
                raise AssertionError("accepted incomplete file coverage")
    originals = check(producer, requests)
    replay = []
    for req, result in zip(requests, originals, strict=True):
        indexed = "file" in req
        digest = hashlib.sha256((repo / req["file"]).read_bytes()).hexdigest() if indexed else None
        if (result.get("verdict") != "PROVEN" or result.get("file_digest") != digest
                or result["subject"] != ("model" if indexed else "source")):
            raise AssertionError((req["symbol"], result.get("reason")))
        replay.append(dict(req, action="replay", certificate=result["certificate"]))
    for out, proof in zip(originals, check(verifier, replay), strict=True):
        if not proof.get("replay") or proof["binding"] != out["binding"] or proof["verdict"] != "PROVEN":
            raise AssertionError("application proof did not replay")

    plain = requests[-1].copy()
    del plain["assume_stdlib"]
    refused, = check(producer, [plain])
    if refused["verdict"] != "UNKNOWN" or "certificate" in refused:
        raise AssertionError("implicit Math binding")
    path = repo / "positions.ts"
    data = path.read_bytes()
    if data.count(b"graphLine - 1") != 1:
        raise AssertionError("review line conversion edit")
    path.write_bytes(data.replace(b"graphLine - 1", b"graphLine - 0"))
    stale, = check(verifier, [replay[-1]])
    if stale["status"] != "stale" or "certificate" in stale:
        raise AssertionError("edited conversion replayed with original evidence")
    current, _ = discover()["toEditorLine"]
    old, = check(producer, [requests[-1]])
    if old["status"] != "stale" or "certificate" in old:
        raise AssertionError("accepted outdated generation")
    changed = dict(requests[-1], **current)
    broken, = check(producer, [changed])
    if (broken["verdict"] != "DISPROVEN" or broken["witness"]["inputs"] != {"graphLine": 1}
            or broken["witness"]["result"] != 1):
        raise AssertionError("missed off-by-one conversion")
    proof, = check(verifier, [dict(changed, action="replay", certificate=broken["certificate"])])
    if not proof.get("replay") or proof["witness"] != broken["witness"]:
        raise AssertionError("conversion regression did not replay")
    print("10 production contracts,", len(blocked), "separate source checks after coverage refusal,",
          "11 replays, stale file and generation, off-by-one edit")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="cbmc-", dir="/tmp" if os.name == "posix" else None) as d:
        producer, verifier = (Path(arg).resolve() for arg in sys.argv[1:])
        exercise(Path(d).resolve(), producer, verifier)
        application_contracts(Path(d).resolve(), producer, verifier)
