"""Execute bounded counter examples independently of the native induction and replay code."""

from collections import Counter
import operator
from pathlib import Path
import sys

from test_verify_matrix import call


GUARDS = {"<": operator.lt, "<=": operator.le, ">": operator.gt, ">=": operator.ge,
          "!=": operator.ne}


def sources(guard, step):
    update = "i += 1" if step > 0 else "i -= 1"
    test = f"i {guard} 0"
    body = f"while ({test}) {{ {update}; }} return i;"
    yield "c", f"int f(int i) {{ {body} }}"
    yield "typescript", f"function f(i:number):number {{ {body} }}"
    yield "rust", f"fn f(mut i:i32)->i32 {{ while {test} {{ {update}; }} i }}"
    yield "python", f"def f(i):\n    while {test}:\n        {update}\n    return i\n"


def cases():
    for step in (1, -1):
        for guard in (("<", "<=", "!=") if step > 0 else (">", ">=", "!=")):
            for start in (-3 * step, 0, 3 * step):
                for lang, source in sources(guard, step):
                    claim = dict(action="check", language=lang, symbol="f", source=source,
                                 requires=f"i == {start}")
                    value = start
                    for trips in range(6):
                        if not GUARDS[guard](value, 0):
                            break
                        value += step
                    else:
                        # The remaining != cases move away from zero.
                        if guard != "!=" or start * step <= 0:
                            raise AssertionError("oracle did not terminate")
                        yield dict(claim, ensures="result == 0"), "UNKNOWN", None
                        continue
                    yield dict(claim, ensures=f"result == {value}"), "PROVEN", None
                    yield dict(claim, ensures=f"result != {value}"), "DISPROVEN", (start, trips, value)


def exercise(producer, checker):
    tests = list(cases())
    outcomes = call(producer, [req for req, _, _ in tests])
    counts = Counter()
    accepted, requests = [], []
    for (req, expected, witness), result in zip(tests, outcomes):
        if result["verdict"] != expected:
            raise AssertionError((req, expected, result["verdict"], result.get("reason")))
        counts[expected] += 1
        if expected == "UNKNOWN":
            if "certificate" in result or not result.get("reason"):
                raise AssertionError((req, "unjustified certificate or missing explanation"))
            continue
        if witness:
            actual = result["witness"]
            if (actual["inputs"]["i"], actual["iterations"], actual["result"]) != witness:
                raise AssertionError((req, witness, actual))
        cert = result["certificate"]
        replay = dict(req, action="replay", certificate=cert)
        requests.extend([replay, dict(replay, certificate=cert[:-1] + "!")])
        accepted.append(result)
    replies = call(checker, requests, "analysis")
    for result, checked, rejected in zip(accepted, replies[::2], replies[1::2]):
        if not checked.get("replay") or any(checked.get(k) != result.get(k)
                                             for k in ("certificate", "verdict", "witness", "binding")):
            raise AssertionError("loop replay changed the conclusion or input")
        if rejected.get("status") != "invalid_evidence" or "certificate" in rejected:
            raise AssertionError("edited loop evidence accepted")
    print(dict(counts), "replayed and rejected edits", len(accepted))


if __name__ == "__main__":
    exercise(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve())
