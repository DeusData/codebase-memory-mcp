"""Compare incremental ledger results and stored proof bytes with clean CLI runs."""

from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile


def identity(name, *deps, body="x"):
    request = dict(action="check", language="c", symbol=name,
                   source=f"int {name}(int x){{return {body};}}", ensures="result==x")
    return dict(id=name, request=request, depends_on=list(deps))


def diamond(body="x"):
    return [identity("provider", body=body), identity("left", "provider"),
            identity("right", "provider"), identity("consumer", "left", "right"),
            identity("unrelated")]


def submit(binary, root, ledger, name, claims, expected, base=None):
    data = dict(run=name, claims=claims)
    if base:
        data["base"] = base
    manifest = root / "input.json"
    manifest.write_text(json.dumps(data), encoding="utf-8")
    env = dict(os.environ, CBM_RUNTIME_DIR=str(root / "runtime"), CBM_CACHE_DIR=str(root / "cache"),
               CBM_TEST_DAEMON_RUNTIME_PARENT=str(root / "runtime"))
    result = subprocess.run(
        [str(binary), "cli", "verify", "--ledger", str(ledger), "--args-file", str(manifest)],
        env=env, text=True, capture_output=True, timeout=60, check=False)
    if result.returncode != expected:
        raise AssertionError((name, result.returncode, result.stdout[:300], result.stderr[:300]))
    if expected != 3:
        return json.loads(result.stdout)


def stored(db, run):
    with closing(sqlite3.connect(db)) as conn:
        return conn.execute(
            "SELECT id,policy,trust,dependencies,verdict,certificate FROM hv_claims "
            "WHERE run=? ORDER BY id", (run,)).fetchall()


def normalized(report):
    return {c["id"]: (c["verdict"], c["status"], c["eligible"], c["binding"])
            for c in report["claims"]}


def abandon_write(db):
    # A disposable subprocess simulates a writer dying after SQLite has
    # spilled pages. No scheduling window, polling for locks or signals.
    script = """
import os, sqlite3, sys
conn = sqlite3.connect(sys.argv[1])
conn.execute('PRAGMA journal_mode=DELETE')
conn.execute('PRAGMA synchronous=FULL')
conn.execute('PRAGMA cache_size=2')
conn.execute('PRAGMA cache_spill=ON')
conn.execute('BEGIN IMMEDIATE')
conn.execute("INSERT INTO hv_runs VALUES('retry','first',64)")
for i in range(64):
    conn.execute("INSERT INTO hv_claims VALUES ('retry', ?, 'policy','trust','','PROVEN',?)",
                 (str(i), 'x' * 8192))
os._exit(0)
"""
    subprocess.run([sys.executable, "-B", "-c", script, str(db)], check=True, timeout=30)
    journal = db.with_name(db.name + "-journal")
    if not journal.is_file() or journal.stat().st_size < 4096:
        raise AssertionError("no rollback journal after interrupted transaction")
    return journal


def recovery(binary, root):
    (root / "runtime").mkdir(exist_ok=True)
    for foreign in (True, False):
        db = root / ("unrelated.db" if foreign else "recover #% ledger.db")
        submit(binary, root, db, "first", diamond(), 0)
        baseline = stored(db, "first")
        if foreign:
            # Even a matching application ID cannot authorize recovery of
            # another schema. Its file and rollback journal must stay intact.
            with closing(sqlite3.connect(db)) as conn:
                conn.execute("CREATE TABLE unrelated(a INTEGER)")
                conn.commit()
        journal = abandon_write(db)
        before = (db.read_bytes(), journal.read_bytes())
        if foreign:
            submit(binary, root, db, "retry", diamond(), 3, "first")
        else:
            manifest = root / "export.json"
            manifest.write_text(json.dumps(dict(export="first")), encoding="utf-8")
            result = subprocess.run([str(binary), "cli", "verify", "--ledger", str(db),
                                     "--args-file", str(manifest)], capture_output=True, timeout=30,
                                    env=dict(os.environ, CBM_RUNTIME_DIR=str(root / "runtime"),
                                             CBM_CACHE_DIR=str(root / "cache"),
                                             CBM_TEST_DAEMON_RUNTIME_PARENT=str(root / "runtime")))
            if (result.returncode != 3 or b"missing_or_incomplete_export" not in result.stdout):
                raise AssertionError(("invalid hot export response", result.returncode,
                                      result.stdout[:100], result.stderr[:100]))
        if not journal.exists() or before != (db.read_bytes(), journal.read_bytes()):
            raise AssertionError("read-only or unrelated operation changed a hot database")
        if not foreign:
            report = submit(binary, root, db, "retry", diamond(), 0, "first")
            if report["replayed"] != 5 or stored(db, "first") != baseline or stored(db, "retry") != baseline:
                raise AssertionError("incomplete recovery")
            print("recovered interrupted publication and preserved foreign journal")


def stress(binary, root):
    # The highest bit is a provider and the lowest bit is a consumer. Lexically
    # earlier consumers become ready at different times for each shape.
    for shape in ("chain", "hub", "dense"):
        for n in (32, 64):
            name = f"{shape}{n}"
            db = root / f"{name}.db"
            ids = [f"node{i:02}" for i in range(n)]
            items = []
            for i, key in enumerate(ids):
                deps = ids[i + 1:]
                if shape == "hub":
                    deps = deps[-1:]
                if shape == "chain":
                    deps = deps[:1]
                items.append(identity(key, *reversed(deps)))
            edges = n * (n - 1) // 2 if shape == "dense" else n - 1
            depth = 1 if shape == "hub" else n - 1
            submit(binary, root, db, "base", items, 0)
            for item in items:
                item["depends_on"].reverse()
            items.reverse()
            same = submit(binary, root, db, "same", items, 0, "base")
            if same["replayed"] != n or stored(db, "base") != stored(db, "same"):
                raise AssertionError((name, "reorder changed evidence"))
            items[0] = identity(ids[-1], body="0")
            warm = submit(binary, root, db, "edit", items, 1, "base")
            other = root / f"{name}-cold.db"
            cold = submit(binary, root, other, "edit", items[::-1], 1)
            if stored(db, "edit") != stored(other, "edit") or normalized(warm) != normalized(cold):
                raise AssertionError((name, "recheck disagrees with clean run"))
            for report in (warm, cold, same):
                score = report["scorecard"]
                if score["dependency_visits"] != edges or score["dependency_depth"] != depth:
                    raise AssertionError((name, score))
            if (warm["replayed"] or warm["blocked"] != n - 1
                    or warm["scorecard"]["dependency_invalidations"] != n - 1):
                raise AssertionError((name, "invalidation mismatch"))
            for report in (warm, cold):
                for i, row in enumerate(report["claims"]):
                    if row["eligible"] or row["id"] != ids[-1-i if shape != "hub" else i-1]:
                        raise AssertionError((name, row))
                    if i:
                        provider = ids[-1] if shape == "hub" else ids[-i]
                        if row["blocked_by"] != provider or row["root_blocker"] != ids[-1]:
                            raise AssertionError((name, row))
            print(name, edges, "visits", depth, "depth", n - 1, "blocked")


def exercise(binary, root):
    (root / "runtime").mkdir()
    db = root / "warm.db"
    submit(binary, root, db, "base", diamond(), 0)
    baseline = stored(db, "base")

    def compare(name, items, code, reused, blocked=0, base="base"):
        fresh = root / f"{name}.db"
        cold = submit(binary, root, fresh, name, items, 0 if code == 2 else code)
        warm = submit(binary, root, db, name, items, code, base)
        if normalized(warm) != normalized(cold) or stored(db, name) != stored(fresh, name):
            raise AssertionError((name, "incremental and clean evidence differ"))
        if warm["replayed"] != reused or warm["blocked"] != blocked or cold["replayed"]:
            raise AssertionError((name, warm["scorecard"]))
        print(name, "matches clean run", reused, "replayed", blocked, "blocked")
        return warm

    same = diamond()[::-1]
    same[1]["depends_on"].reverse()
    compare("reordered", same, 0, 5)
    compare("broken", diamond("0"), 1, 1, 3)
    compare("restored", diamond(), 0, 1, base="broken")
    compare("equivalent", diamond("(x)"), 0, 1)
    for name, additions in (("deleted", []), ("renamed", [identity("replacement")])):
        result = compare(name, diamond()[:-1] + additions, 2, 4)
        if result["removed"] != ["unrelated"]:
            raise AssertionError((name, "removed obligation missing"))

    # Both faults must leave the baseline intact. The second fails after a valid first row.
    for bad in ([identity("a", "b"), identity("b", "a")],
                [identity("a"), dict(id="z", request=dict(action="check"))]):
        submit(binary, root, db, "retry", bad, 3, "base")
        with closing(sqlite3.connect(db)) as conn:
            if (conn.execute("SELECT COUNT(*) FROM hv_runs WHERE run='retry'").fetchone()[0]
                    or stored(db, "retry") or stored(db, "base") != baseline):
                raise AssertionError("partial publication")
    compare("retry", diamond(), 0, 5)
    # Simulate cache loss in the disposable fixture, leaving original policy and verdict intact.
    with closing(sqlite3.connect(db)) as conn:
        with conn:
            conn.execute("UPDATE hv_claims SET certificate=NULL WHERE run='retry' AND id='provider'")
    compare("lostcache", diamond(), 0, 1, base="retry")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="cbmi-", dir="/tmp" if os.name == "posix" else None) as d:
        exercise(Path(sys.argv[1]).resolve(), Path(d).resolve())
        recovery(Path(sys.argv[1]).resolve(), Path(d).resolve())
        stress(Path(sys.argv[1]).resolve(), Path(d).resolve())
