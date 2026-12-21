"""Independent 8-bit truth tables for C and Rust source checks, witnesses and replay."""

from collections import Counter
import operator
from pathlib import Path
import sys

from test_verify_matrix import call


def quotient(x, y):
    # Both languages round signed division toward zero.
    return (abs(x) // abs(y)) * (-1 if (x < 0) != (y < 0) else 1)


OPS = {"+": operator.add, "-": operator.sub, "*": operator.mul, "/": quotient,
       "%": lambda x, y: x - quotient(x, y) * y, "&": operator.and_, "|": operator.or_,
       "^": operator.xor, "<<": operator.lshift, ">>": operator.rshift}
WRAP = {"wrapping_add": "+", "wrapping_sub": "-", "wrapping_mul": "*"}


def functions():
    for lang in ("c", "rust"):
        for signed in (False, True):
            lo = -128 if signed else 0
            ctype = "signed char" if signed else "unsigned char"
            rtype = "i8" if signed else "u8"
            for op in list(OPS) + (list(WRAP) if lang == "rust" else []):
                for operand in (1, 3, 7):
                    expr = f"x.{op}({operand})" if op in WRAP else f"x {op} {operand}"
                    source = (f"{ctype} f({ctype} x){{return {expr};}}" if lang == "c"
                              else f"fn f(x:{rtype})->{rtype}{{{expr}}}")
                    req = dict(action="check", language=lang, symbol="f", source=source)
                    fn = OPS[WRAP.get(op, op)]
                    values = [(x, fn(x, operand)) for x in range(lo, lo + 256)]
                    # The C profile excludes shifts of negative operands. Small
                    # constants keep all intermediate C operations within i32.
                    if lang == "c" and signed and op in ("<<", ">>"):
                        yield req, None
                    elif (lang == "c" and not signed) or op in WRAP or (lang == "rust" and op == "<<"):
                        yield req, [(x, (v - lo) % 256 + lo) for x, v in values]
                    elif any(v < lo or v >= lo + 256 for _, v in values):
                        yield req, None
                    else:
                        yield req, values


def cases():
    for req, table in functions():
        if table is None:
            # A violation at the start must not hide an undefined operation later.
            yield dict(req, ensures="result > 256"), None, None
            continue
        maximum = max(v for _, v in table)
        witness = next((x, v) for x, v in table if v == maximum)
        yield dict(req, ensures=f"result <= {maximum}"), table, None
        yield dict(req, ensures=f"result < {maximum}"), table, witness


def exercise(producer, checker):
    tests = list(cases())
    outcomes = call(producer, [t[0] for t in tests])
    counts = Counter()
    requests, accepted = [], []
    for (req, table, witness), result in zip(tests, outcomes):
        expected = "UNKNOWN" if table is None else "DISPROVEN" if witness else "PROVEN"
        if result["verdict"] != expected:
            raise AssertionError((req, expected, result.get("status"), result.get("reason")))
        counts[expected] += 1
        if table is None:
            if result["status"] != "definedness_unknown" or not result.get("reason") or "certificate" in result:
                raise AssertionError((req, "unsound definedness response"))
            continue
        cert = result["certificate"]
        prefix, payload = cert.split(":", 1)
        rows = "".join(f"{y % 256:02x}" for _, y in table)
        tail = "P" if not witness else "D" + "".join(f"{v % (1 << 32):08x}" for v in witness)
        if not cert.startswith("HW1.") or result["steps"] != 256 or payload != rows + tail:
            raise AssertionError((req, "incorrect result table or conclusion"))
        if witness:
            actual = result["witness"]
            if (actual["inputs"]["x"], actual["result"]) != witness:
                raise AssertionError((req, "wrong first witness"))
        tampered = rows[:256] + ("0" if rows[256] != "0" else "1") + rows[257:]
        replay = dict(req, action="replay", certificate=cert)
        requests.extend([replay, dict(replay, certificate=prefix + ":" + tampered + tail)])
        accepted.append(result)
    replies = call(checker, requests, "analysis")
    for result, checked, rejected in zip(accepted, replies[::2], replies[1::2]):
        if not checked.get("replay") or any(checked.get(k) != result.get(k)
                                             for k in ("certificate", "verdict", "witness", "binding")):
            raise AssertionError("checker disagrees with producer")
        if rejected.get("status") != "invalid_evidence" or "certificate" in rejected:
            raise AssertionError("altered interior row accepted")
    print(dict(counts), "replayed and rejected edits", len(accepted))


if __name__ == "__main__":
    exercise(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve())
