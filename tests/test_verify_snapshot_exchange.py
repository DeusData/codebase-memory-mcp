"""Exchange one generated snapshot at the same absolute path on both test hosts."""

import argparse
from contextlib import closing
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile

from test_verify_replay import invoke


SOURCE = "int identity(int i){return i;}\nint f(int x){return identity(x);}\n"


def fixtures():
    yield dict(language="c", file="calls.c", symbol="identity",
               qualified_name="fixture.calls.identity", ensures="result==i"), 0
    yield dict(rule="acyclic", edge_type="CALLS"), 0
    scope = json.dumps({"from": ["fixture.calls.f"], "to": ["fixture.calls.identity"]})
    yield dict(rule="no_path", edge_type="CALLS", scope=scope), 1


def produce(binary, work, bundle):
    bundle.mkdir()
    repo = bundle / "project"
    repo.mkdir()
    (repo / "calls.c").write_bytes(SOURCE.encode())
    runtime, cache = work / "run", work / "cache"
    invoke(binary, runtime, cache, dict(repo_path=str(repo), name="fixture", mode="full"),
           command="index_repository")
    evidence = []
    for req, code in fixtures():
        result = invoke(binary, runtime, cache, dict(req, project="fixture", action="check"), code)
        generation = result.get("store_generation", result["generation"])
        if result["verdict"] != ("DISPROVEN" if code else "PROVEN"):
            raise AssertionError("incorrect fixture verdict")
        evidence.append(dict(generation=generation, binding=result["binding"],
                             certificate=result["certificate"], witness=result.get("witness")))
    if len({item["generation"] for item in evidence}) != 1:
        raise AssertionError("mixed snapshots")
    # Transfer just the generated project database, including committed WAL pages.
    database = bundle / "fixture.db"
    with closing(sqlite3.connect((cache / "fixture.db").as_uri() + "?mode=ro", uri=True)) as src:
        with closing(sqlite3.connect(database)) as dest:
            src.backup(dest)
    data = dict(snapshot=hashlib.sha256(database.read_bytes()).hexdigest(), evidence=evidence)
    (bundle / "claims.json").write_text(json.dumps(data), encoding="utf-8")
    print("Produced", len(evidence), "indexed claims", data["snapshot"], generation)


def check(binary, work, bundle):
    data = json.loads((bundle / "claims.json").read_text(encoding="utf-8"))
    database = bundle / "fixture.db"
    if (hashlib.sha256(database.read_bytes()).hexdigest() != data["snapshot"]
            or (bundle / "project" / "calls.c").read_bytes() != SOURCE.encode()):
        raise AssertionError("fixture changed in transfer")
    runtime, cache = work / "run", work / "cache"
    cache.mkdir()
    shutil.copyfile(database, cache / "fixture.db")
    for (req, code), item in zip(fixtures(), data["evidence"], strict=True):
        cert = item["certificate"]
        request = dict(req, project="fixture", expected_generation=item["generation"],
                       action="replay", certificate=cert)
        result = invoke(binary, runtime, cache, request, code)
        if (result.get("replay") is not True or result.get("verdict") != ("DISPROVEN" if code else "PROVEN")
                or any(result.get(key) != item[key] for key in ("binding", "witness", "certificate"))):
            raise AssertionError(("replay mismatch", req, result.get("reason")))
        for change, exit_code, status in (
                (dict(certificate=cert[:-1] + "!"), 3, "invalid_evidence"),
                (dict(expected_generation="outdated"), 2, "stale")):
            rejected = invoke(binary, runtime, cache, dict(request, **change), exit_code)
            if (rejected.get("verdict") != "UNKNOWN" or rejected.get("status") != status
                    or "certificate" in rejected or not rejected.get("reason")):
                raise AssertionError(("unjustified evidence", req, rejected.get("status")))
    print("Replayed three indexed claims and rejected three edits and three stale pins", data["snapshot"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["produce", "check"])
    parser.add_argument("binary", type=Path)
    parser.add_argument("bundle", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="hvx-", dir="/tmp") as temp:
        (produce if args.action == "produce" else check)(
            args.binary.resolve(), Path(temp).resolve(), args.bundle.resolve())
