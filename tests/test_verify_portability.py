"""Exchange self-contained verification evidence between builds of the same revision."""

import argparse
import json
from pathlib import Path

from test_verify_matrix import call, rows
from test_verify_replay import claims


def fixtures():
    for _, request, code in claims():
        if "project" not in request:
            yield dict(request, action="check"), "DISPROVEN" if code else "PROVEN"
    for request, want in rows():
        if want != "UNKNOWN":
            yield request, want


def produce(binary, path):
    requests, outcomes = zip(*fixtures())
    answers = call(binary, requests)
    if [a["verdict"] for a in answers] != list(outcomes):
        raise AssertionError("Unexpected producer verdicts")
    certs = [a["certificate"] for a in answers]
    with path.open("x", encoding="utf-8") as output:
        json.dump(certs, output, separators=(",", ":"))
    print("Produced", len(certs), "portable certificates")


def check(binary, path):
    certs = json.loads(path.read_text(encoding="utf-8"))
    requests, outcomes = zip(*fixtures())
    if not isinstance(certs, list) or len(requests) != len(certs):
        raise AssertionError("Wrong number of certificates")
    checks = []
    for req, cert in zip(requests, certs):
        if not isinstance(cert, str) or not cert:
            raise AssertionError("Missing certificate")
        claim = dict(req, action="replay", certificate=cert)
        claim.pop("hint", None)
        checks.extend([claim, dict(claim, certificate=cert[:-1] + "!")])
    answers = call(binary, checks, "analysis")
    for i, (cert, want) in enumerate(zip(certs, outcomes)):
        accepted, rejected = answers[2 * i:2 * i + 2]
        if (accepted.get("replay") is not True or accepted.get("verdict") != want
                or accepted.get("certificate") != cert):
            raise AssertionError(("Replay mismatch", i, accepted.get("status")))
        if rejected.get("status") != "invalid_evidence" or "certificate" in rejected:
            raise AssertionError(("Accepted altered certificate", i))
    print("Replayed", len(certs), "portable certificates and rejected all edited copies")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["produce", "check"])
    parser.add_argument("binary", type=Path)
    parser.add_argument("file", type=Path)
    args = parser.parse_args()
    (produce if args.action == "produce" else check)(args.binary.resolve(), args.file)
