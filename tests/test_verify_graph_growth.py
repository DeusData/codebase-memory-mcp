"""Deterministic k/2k graph work checks across the CLI and independent replay binary."""

import json
import os
from pathlib import Path
import sys
import tempfile

from test_verify_replay import invoke


def generate(repo, shape, size):
    repo.mkdir()
    # The target participates in CALLS but has no incoming edges.
    (repo / "target.c").write_text(
        "int terminal(int x){return x;}\nint isolated(int x){return terminal(x);}\n",
        encoding="utf-8")
    if shape == "shared":
        # One package, one provider and many files using the same summary.
        (repo / "provider.c").write_text("int shared(int x){return x;}\n", encoding="utf-8")
        for i in range(size):
            (repo / f"unit{i}.c").write_text(
                f"int f{i}(int x){{return shared(x);}}\n", encoding="utf-8")
    elif shape == "modules":
        for i in range(size):
            (repo / f"unit{i}.c").write_text(
                f"int leaf{i}(int x){{return x;}}\nint f{i}(int x){{return leaf{i}(x);}}\n",
                encoding="utf-8")
    else:
        body = ["int f0(int x){return x;}\n"]
        for i in range(1, size + 1):
            parent = i - 1 if shape == "chain" else 0
            body.append(f"int f{i}(int x){{return f{parent}(x);}}\n")
        (repo / "unit.c").write_text("".join(body), encoding="utf-8")


def measure(root, producer, verifier, shape, size):
    project = f"{shape}{size}"
    repo = root / project
    generate(repo, shape, size)
    runtime, cache = root / "p", root / "db"
    invoke(producer, runtime, cache, dict(repo_path=str(repo), name=project, mode="full"),
           command="index_repository")
    source = f"{project}.unit.f{size}" if shape == "chain" else project + ".*"
    scope = json.dumps({"from": [source], "to": [project + ".target.isolated"]})
    claim = dict(action="check", rule="no_path", edge_type="CALLS", scope=scope)
    result = invoke(producer, runtime, cache, dict(claim, project=project))
    if (result["verdict"] != "PROVEN" or result["edges"] != size + 1
            or (shape == "chain" and result["scope_counts"]["from"] != 1)
            or result["scope_counts"]["to"] != 1):
        raise AssertionError((project, result["verdict"], result.get("edges")))
    request = dict(claim, project=project, action="replay", certificate=result["certificate"])
    checked = invoke(verifier, root / "v", cache, request)
    if (checked.get("replay") is not True or checked["work"]["search_edge_visits"] != 0
            or any(checked[k] != result[k] for k in ("verdict", "binding", "certificate"))):
        raise AssertionError((project, "replay disagreement"))
    batch = dict(run=project, claims=[dict(id=f"c{i}", request=claim) for i in range(4)])
    report = invoke(producer, runtime, cache, dict(action="check", project=project,
                                                   manifest=json.dumps(batch)))
    score = report["scorecard"]
    if (score["proven"], score["projection_loads"], score["projection_reuses"]) != (4, 1, 3):
        raise AssertionError((project, score))
    work = result["work"]
    return dict(nodes=result["nodes"], selectors=work["selector_checks"],
                projection=work["projection_edges"], search=work["search_edge_visits"],
                checker=checked["work"]["checker_edge_visits"])


def linear(small, large):
    return small >= 64 and 145 * small <= 100 * large <= 275 * small


def exercise(root, producer, verifier):
    for shape in ("chain", "hub", "modules", "shared"):
        a, b = [measure(root, producer, verifier, shape, k) for k in (64, 128)]
        print(shape, a, b)
        for key in a:
            if not linear(a[key], b[key]):
                raise AssertionError((shape, key, a[key], b[key]))
        # Negative control simulates a full projection scan for every node.
        if linear(a["nodes"] * a["projection"], b["nodes"] * b["projection"]):
            raise AssertionError("quadratic control accepted")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="cbmg-", dir="/tmp" if os.name == "posix" else None) as d:
        exercise(Path(d).resolve(), *(Path(arg).resolve() for arg in sys.argv[1:]))
