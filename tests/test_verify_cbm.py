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


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="cbmc-", dir="/tmp" if os.name == "posix" else None) as d:
        exercise(Path(d).resolve(), *(Path(arg).resolve() for arg in sys.argv[1:]))
