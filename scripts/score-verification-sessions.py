"""Score frozen A/B/C/D verification sessions from JSON Lines. No network or model calls."""

import argparse
import json
import math
from pathlib import Path
from statistics import mean


def fraction(values):
    """Report counts and a Wilson interval. A missing denominator has no estimate."""
    n = len(values)
    count = sum(values)
    summary = dict(n=n, count=count, fraction=None, wilson95=None)
    if n:
        p = count / n
        z = 1.959963984540054
        weight = 1 + z * z / n
        center = (p + z * z / (2 * n)) / weight
        delta = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / weight
        summary.update(fraction=p, wilson95=[max(0, center - delta), min(1, center + delta)])
    return summary


def latency(values):
    if not values:
        return None
    values.sort()
    return {f"p{q}": values[math.ceil(q * len(values) / 100) - 1] for q in (50, 95, 99)}


def valid(row):
    strings = ("task", "model", "settings", "dataset", "prompt", "machine")
    counts = ("calls", "retries", "verify_calls", "tokens", "peak_rss")
    flags = ("should_verify", "correct", "incorrect_decision")
    if not isinstance(row, dict) or any(type(row.get(k)) is not str or not row[k] for k in strings):
        return False
    if row.get("arm") not in ("A", "B", "C", "D") or type(row.get("seed")) is not int:
        return False
    if row.get("temperature") not in ("cold", "warm"):
        return False
    if any(type(row.get(k)) is not bool for k in flags):
        return False
    if any(type(row.get(k)) is not int or row[k] < 0 for k in counts):
        return False
    if row["verify_calls"] > row["calls"] or row["retries"] > row["calls"]:
        return False
    if row["arm"] == "A" and row["verify_calls"]:
        return False
    if row["incorrect_decision"] and row["correct"]:
        return False
    if row["verify_calls"]:
        if type(row.get("first_valid")) is not bool:
            return False
    elif row.get("first_valid") is not None:
        return False
    for field in ("elapsed_ms", "cpu_ms"):
        if type(row.get(field)) not in (int, float) or not math.isfinite(row[field]) or row[field] < 0:
            return False
    grade = row.get("explanation_score")
    return grade is None or (type(grade) in (int, float) and 0 <= grade <= 1)


def trial_id(row):
    return f"{row['task']}/{row['seed']}/{row['temperature']}"


def summarize(rows):
    groups = {}
    fixed = ("model", "settings", "dataset", "prompt", "machine", "temperature", "should_verify")
    for number, row in enumerate(rows, 1):
        if not valid(row):
            raise ValueError(f"Invalid trial at row {number}")
        group = groups.setdefault((row["task"], row["seed"], row["temperature"]), {})
        if row["arm"] in group:
            raise ValueError(f"Repeated arm at row {number}")
        if group and any(row[key] != next(iter(group.values()))[key] for key in fixed):
            raise ValueError(f"Unmatched trial at row {number}")
        group[row["arm"]] = row
    if not groups or any(set(g) != set("ABCD") for g in groups.values()):
        raise ValueError("Require one complete A/B/C/D set per task, seed and temperature")
    report = {}
    for arm in "ABCD":
        cases = [groups[k][arm] for k in sorted(groups)]
        graded = [r["explanation_score"] for r in cases if r.get("explanation_score") is not None]
        ordinary = [r for r in cases if not r["should_verify"]]
        correct = fraction([r["correct"] for r in cases])
        tokens = sum(r["tokens"] for r in cases)
        report[arm] = dict(
            correct=correct,
            selected_when_needed=fraction([bool(r["verify_calls"]) for r in cases if r["should_verify"]]),
            appropriate=fraction([bool(r["verify_calls"]) == r["should_verify"] for r in cases]),
            first_valid=fraction([r["first_valid"] for r in cases if r["verify_calls"]]),
            unnecessary=fraction([bool(r["verify_calls"]) for r in ordinary]),
            incorrect_decisions=[trial_id(r) for r in cases if r["incorrect_decision"]],
            ordinary_regressions=[trial_id(r) for r in ordinary
                                  if not r["correct"] and groups[r["task"], r["seed"], r["temperature"]]["A"]["correct"]],
            blind_graded=len(graded), blind_mean=mean(graded) if graded else None,
            calls=sum(r["calls"] for r in cases), retries=sum(r["retries"] for r in cases),
            tokens=tokens, tokens_per_correct=tokens / correct["count"] if correct["count"] else None,
            cpu_ms=sum(r["cpu_ms"] for r in cases), peak_rss=max(r["peak_rss"] for r in cases),
            latency_ms={key: latency([r["elapsed_ms"] for r in cases if r["temperature"] == key])
                        for key in ("cold", "warm")},
        )
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trials", type=Path)
    args = parser.parse_args()
    with args.trials.open(encoding="utf-8") as fh:
        output = summarize(json.loads(line) for line in fh)
    print(json.dumps(output, indent=2, allow_nan=False))
