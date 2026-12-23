"""Offline contract checks against pinned upstream declarations.

See docs/HYBRID_VERIFICATION_PLAN.md for the checkout layout. Read only the
pinned ranges as data. Never import, execute or index the external projects.
"""

import argparse
from dataclasses import dataclass
import hashlib
from pathlib import Path

from test_verify_matrix import call


@dataclass(frozen=True)
class Case:
    language: str
    symbol: str
    path: str
    first: int
    last: int
    sha256: str
    contracts: tuple
    # The edit must refute the first contract at the expected input.
    edit: tuple
    witness: dict
    result: object


CASES = (
    Case("c", "siptlw", "c/src/siphash.c", 49, 55,
         "e3163652ad94697b6aa7627581e4b0d7a08b6ee49a86a00353d7732ce5a83362",
         (("c == 65", "result == 97"), ("c < 65", "result == c"),
          ("c > 90", "result == c"), ("c >= 65 && c <= 90", "result > c")),
         ("'a'", "'b'"), {"c": 65}, 98),
    Case("python", "_if_modified_since_passes", "django/django/utils/cache.py", 266, 271,
         "59302824d6ed465900dde6e9b2934b72164e2f623e80002e0f1205354e21fa4f",
         (("last_modified == 1 && if_modified_since == 1", "result == false"),
          ("last_modified == 0", "result == true"),
          ("last_modified > if_modified_since", "result == true"),
          ("last_modified != 0 && last_modified <= if_modified_since", "result == false")),
         (" > ", " >= "), {"last_modified": 1, "if_modified_since": 1}, True),
    Case("python", "unpickle_lazyobject", "django/django/utils/functional.py", 375, 380,
         "8bd23d60622fbbc03982459d2d4188e761e80e93c6702b4854270f6995ef86d1",
         (("wrapped == -1", "result == wrapped"), ("true", "result == wrapped")),
         ("return wrapped", "return 0"), {"wrapped": -1}, 0),
    Case("go", "maximum", "go/pkg/registry/core/service/ipallocator/bitmap.go", 132, 137,
         "ede6f6d4e870bc643334625c059759baa29b7884ebbf3dc15696976493c65da0",
         (("a == 0 && b == 1", "result >= b"), ("true", "result >= a"),
          ("true", "result >= b"), ("a >= b", "result == a"), ("a < b", "result == b")),
         ("a > b", "a < b"), {"a": 0, "b": 1}, 0),
    Case("rust", "default_dynamic_search_rule_active",
         "rust/crates/meilisearch-types/src/dynamic_search_rules.rs", 243, 245,
         "efbd892dd4df2f3b33ddb242d85144cd631d08dc011bbf3413fa4d3bec80d6f5",
         (("true", "result == true"),), ("true", "false"), {}, False),
    Case("typescript", "positionIsSynthesized", "typescript/src/compiler/utilities.ts", 10265, 10269,
         "3e87f40c5f136a2cf09c5b7ba312c297dcdaadc02114dadcb40d9dcce5af527b",
         (("pos == 0", "result == false"), ("pos >= 0", "result == false"),
          ("pos < 0", "result == true")),
         ("pos >= 0", "pos > 0"), {"pos": 0}, True),
)


def declaration(root, path, first, last, expected):
    lines = (root / path).read_bytes().split(b"\n")
    data = b"\n".join(lines[first - 1:last]).removesuffix(b"\r")
    if hashlib.sha256(data).hexdigest() != expected:
        raise ValueError(f"{path}:{first}-{last} changed. Check revision and line endings.")
    return data.decode("utf-8")


def refused(out, status):
    if (out.get("status") != status or out.get("verdict") != "UNKNOWN"
            or "certificate" in out or not out.get("reason")):
        raise AssertionError(("expected refusal", status, out.get("status")))


def exercise(root, producer, verifier):
    requests, comparisons, checks = [], [], []
    for case in CASES:
        source = declaration(root, case.path, case.first, case.last, case.sha256)
        if source.count(case.edit[0]) != 1:
            raise AssertionError(("ambiguous mutation", case.symbol))
        edited = source.replace(*case.edit)
        for index, (pre, post) in enumerate(case.contracts):
            req = dict(action="check", source=source, symbol=case.symbol, language=case.language,
                       requires=pre, ensures=post)
            requests.append(req)
            checks.append((case, edited))
            if index == 0:
                comparisons.append(dict(req, action="compare", base_source=source, source=edited))

    originals = call(producer, requests)
    if originals != call(producer, requests[::-1], "core")[::-1]:
        raise AssertionError("Core or ordering changed source results")
    replays = []
    for req, (case, edited), proof in zip(requests, checks, originals, strict=True):
        if proof["verdict"] != "PROVEN" or not proof.get("assumption"):
            raise AssertionError((case.symbol, req["ensures"], proof["verdict"], proof.get("reason")))
        replays.append((req, proof, edited))

    for case, req, pair in zip(CASES, comparisons, call(producer, comparisons), strict=True):
        if pair.get("change") != "regressed" or pair["base"]["verdict"] != "PROVEN":
            raise AssertionError(("missed regression", case.symbol, pair.get("change")))
        result = pair["candidate"]
        w = result["witness"]
        if (result["verdict"] != "DISPROVEN" or w["inputs"] != case.witness
                or type(w["result"]) is not type(case.result) or w["result"] != case.result):
            raise AssertionError(("wrong counterexample", case.symbol, w))
        replay = dict(req, action="check")
        del replay["base_source"]
        replays.append((replay, result, req["base_source"]))

    batch = []
    for req, result, changed in replays:
        cert = result["certificate"]
        replay = dict(req, action="replay", certificate=cert)
        batch.extend((replay, dict(replay, source=changed), dict(replay, certificate=cert[:-1] + "!")))
    answers = call(verifier, batch)
    for (_, result, _), same, stale, corrupt in zip(
            replays, answers[::3], answers[1::3], answers[2::3], strict=True):
        if not same.get("replay") or any(result.get(key) != same.get(key) for key in
                ("binding", "verdict", "profile", "assumption", "witness", "certificate")):
            raise AssertionError(("replay mismatch", result["symbol"]))
        refused(stale, "stale")
        refused(corrupt, "invalid_evidence")

    # The adjacent Django helper can return integer zero instead of a Boolean.
    src = declaration(root, "django/django/utils/cache.py", 239, 244,
                      "b5e5c93bdc2372437947914f29c6bb0f1b129a63e2ba027138c1b8941bb309ab")
    negative = dict(action="check", source=src, language="python", symbol="_if_unmodified_since_passes",
                    requires="last_modified == 0", ensures="result == false")
    refused(call(producer, [negative])[0], "unsupported")
    print(f"{len(CASES)} pinned functions, {len(originals)} proofs, {len(comparisons)} regressions, "
          f"{len(replays)} replays with stale and altered controls, 1 unsupported return")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("corpus", type=Path)
    parser.add_argument("producer", type=Path)
    parser.add_argument("verifier", type=Path)
    args = parser.parse_args()
    exercise(args.corpus.resolve(), args.producer.resolve(), args.verifier.resolve())
