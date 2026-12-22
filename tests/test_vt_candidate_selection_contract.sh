#!/usr/bin/env bash
# Contract: candidate staging, VT-policy selection, and final archive
# reconciliation form one content-bound fail-closed boundary.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FIX="$(mktemp -d "${TMPDIR:-/tmp}/cbm-vt-select.XXXXXX")"
trap 'rm -rf "$FIX"' EXIT

STAGE="$ROOT/scripts/ci/stage-release-candidates.py"
SELECT="$ROOT/scripts/ci/select-release-candidates.py"
VERIFY="$ROOT/scripts/ci/verify-release-selection.py"
for tool in "$STAGE" "$SELECT" "$VERIFY"; do
    [[ -x "$tool" ]] || { echo "FAIL: missing executable candidate-boundary tool: $tool" >&2; exit 1; }
done

python3 - "$ROOT" "$FIX" <<'PY'
from __future__ import annotations

import csv
import hashlib
import io
import itertools
import os
import pathlib
import random
import shutil
import stat
import subprocess
import sys
import tarfile
import zipfile

root = pathlib.Path(sys.argv[1])
fix = pathlib.Path(sys.argv[2])
stage_tool = root / "scripts/ci/stage-release-candidates.py"
select_tool = root / "scripts/ci/select-release-candidates.py"
verify_tool = root / "scripts/ci/verify-release-selection.py"

TARGETS = (
    "linux-amd64", "linux-arm64", "linux-amd64-portable",
    "linux-arm64-portable", "darwin-amd64", "darwin-arm64",
    "windows-amd64", "windows-arm64",
)
VARIANTS = ("unstripped", "debug-stripped", "locals-stripped", "stripped")
ORDER = ("stripped", "locals-stripped", "debug-stripped", "unstripped")
# Candidate forms per platform (policy cbm-vt-candidate-selection-v2): macOS
# adds `strip -x`; Windows publishes no unstripped form.
FORMS = {
    "linux": ("unstripped", "debug-stripped", "stripped"),
    "darwin": ("unstripped", "debug-stripped", "locals-stripped", "stripped"),
    "windows": ("debug-stripped", "stripped"),
}


def target_variants(target: str) -> tuple[str, ...]:
    return FORMS[target.split("-", 1)[0]]


def target_order(target: str) -> tuple[str, ...]:
    return tuple(variant for variant in ORDER if variant in target_variants(target))


CANDIDATE_COUNT = sum(len(target_variants(target)) for target in TARGETS)
FIELDS = (
    "target", "variant", "relative_path", "source_sha256", "pre_sign_sha256",
    "sha256", "size", "format", "architecture", "linkage", "transform",
    "signature", "strip_tool", "strip_version", "pair_verification",
)
RESULT_FIELDS = (
    "scan_path", "sha256", "size", "association_count", "completed_engines",
    "total_engines", "malicious", "suspicious", "analysis_id",
    "microsoft_category", "microsoft_result", "policy_classification",
    "microsoft_engine_version", "microsoft_engine_update", "virustotal_url",
    "detections", "isolated_evidence",
)
ARCHIVES = tuple(
    f"codebase-memory-mcp-{target}.tar.gz"
    for target in TARGETS if not target.startswith("windows-")
) + tuple(
    f"codebase-memory-mcp-{target}.zip"
    for target in TARGETS if target.startswith("windows-")
) + tuple(
    f"codebase-memory-mcp-{target}.mcpb"
    for target in TARGETS
    if target.startswith(("darwin-", "windows-")) or target.endswith("-portable")
)


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def run(*argv: object) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, *(str(item) for item in argv)],
                          text=True, capture_output=True)


def require(condition: bool, message: str) -> None:
    if not condition:
        raise AssertionError(message)


def manifest(path: pathlib.Path) -> tuple[dict[str, str], list[dict[str, str]]]:
    lines = path.read_text(encoding="utf-8").splitlines()
    marker = lines[0]
    metadata: dict[str, str] = {}
    cursor = 1
    while cursor < len(lines) and lines[cursor].startswith("# "):
        key, separator, value = lines[cursor][2:].partition("=")
        require(bool(separator), f"malformed metadata in {path}")
        metadata[key] = value
        cursor += 1
    return {"marker": marker, **metadata}, list(csv.DictReader(lines[cursor:], delimiter="\t"))


def write_tsv(path: pathlib.Path, marker: str, metadata: dict[str, object],
              fields: tuple[str, ...], rows: list[dict[str, object]]) -> None:
    with path.open("w", encoding="utf-8", newline="") as handle:
        handle.write(f"# {marker}\n")
        for key, value in metadata.items():
            handle.write(f"# {key}={value}\n")
        writer = csv.DictWriter(handle, fieldnames=fields, delimiter="\t", lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


def candidate_bytes(target: str, variant: str) -> bytes:
    linked = f"codebase-memory-mcp:{target}:same-linker-output\n".encode()
    suffix = {
        "unstripped": b"debug-and-local-symbols\n",
        "debug-stripped": b"local-symbols-only\n",
        "locals-stripped": b"global-symbols-only\n",
        "stripped": b"stripped\n",
    }[variant]
    return linked + suffix


def make_artifacts(directory: pathlib.Path, *, reverse: bool = False) -> dict[tuple[str, str], bytes]:
    objects: dict[tuple[str, str], bytes] = {}
    targets = list(reversed(TARGETS)) if reverse else list(TARGETS)
    for index, target in enumerate(targets):
        artifact = directory / f"download-{index:02d}" / "nested" / target
        artifact.mkdir(parents=True)
        rows = []
        # The linker output, which a product without an unstripped form never
        # publishes as a candidate.
        source_hash = digest(candidate_bytes(target, "unstripped"))
        for variant in target_variants(target):
            name = "codebase-memory-mcp.exe" if target.startswith("windows-") else "codebase-memory-mcp"
            data = candidate_bytes(target, variant)
            objects[target, variant] = data
            path = artifact / variant / name
            path.parent.mkdir()
            path.write_bytes(data)
            path.chmod(0o500)
            rows.append({
                "target": target,
                "variant": variant,
                "relative_path": f"{variant}/{name}",
                "source_sha256": source_hash,
                "pre_sign_sha256": digest(data),
                "sha256": digest(data),
                "size": len(data),
                "format": "pe" if target.startswith("windows-") else "macho" if target.startswith("darwin-") else "elf",
                "architecture": target.split("-")[1],
                "linkage": "portable" if target.endswith("-portable") else "dynamic" if target.startswith("linux-") else "native",
                "transform": {"unstripped": "copy", "debug-stripped": "strip-debug",
                              "locals-stripped": "strip-locals", "stripped": "strip"}[variant],
                "signature": "adhoc-verified" if target.startswith("darwin-") else "not-applicable",
                "strip_tool": "contract-strip",
                "strip_version": "1.0",
                "pair_verification": "same-linker-output-v1",
            })
        write_tsv(artifact / "candidate-provenance.tsv",
                  "cbm-release-candidate-provenance-v1", {}, FIELDS, rows)
        # Required target-bound notice adjacent to each downloaded artifact.
        (artifact / "THIRD_PARTY_NOTICES.md").write_text(
            f"third-party notice for {target}\n", encoding="utf-8")
    return objects


def invoke_stage(source: pathlib.Path, output: pathlib.Path) -> subprocess.CompletedProcess[str]:
    return run(stage_tool, source, output, "--expect-targets", 8, "--expect-candidates", CANDIDATE_COUNT)


artifacts = fix / "artifacts"
candidate_data = make_artifacts(artifacts)
staged = fix / "scan"
result = invoke_stage(artifacts, staged)
require(result.returncode == 0, f"valid 8-target candidate set rejected: {result.stdout}{result.stderr}")
require(sorted(path.name for path in staged.iterdir()) ==
        ["associations.tsv", "candidates.tsv", "notices", "objects", "scan-set.tsv"],
        "stager output is not the exact atomic bundle")

cmeta, candidates = manifest(staged / "candidates.tsv")
require(cmeta["marker"] == "# cbm-release-candidates-v1", "candidate marker changed")
# 4 linux x 3 + 2 darwin x 4 + 2 windows x 2: the per-platform sets keep the
# release at 24 candidates, so the scan budget is unchanged.
require(CANDIDATE_COUNT == 24, "fixture form sets drifted from the 24-candidate budget")
require(cmeta.get("targets") == "8" and cmeta.get("candidates") == "24", "candidate counts not bound")
require([(row["target"], row["variant"]) for row in candidates] ==
        [(target, variant) for target in TARGETS for variant in target_variants(target)],
        "candidate rows are not in canonical target/variant order")
require(not any(row["target"].startswith("windows-") and row["variant"] == "unstripped"
                for row in candidates), "a Windows unstripped candidate was staged")
require(sum(row["variant"] == "locals-stripped" for row in candidates) == 2 and
        all(row["target"].startswith("darwin-") for row in candidates
            if row["variant"] == "locals-stripped"),
        "locals-stripped must be staged for exactly the two macOS products")
for target in TARGETS:
    notice = staged / "notices" / target / "THIRD_PARTY_NOTICES.md"
    require(notice.read_text(encoding="utf-8") == f"third-party notice for {target}\n",
            f"wrong/missing target notice: {target}")

# Discovery/row order must not affect any staged manifest bytes.
reverse_artifacts = fix / "reverse-artifacts"
make_artifacts(reverse_artifacts, reverse=True)
reverse_stage = fix / "reverse-scan"
result = invoke_stage(reverse_artifacts, reverse_stage)
require(result.returncode == 0, f"reverse-order artifact set rejected: {result.stdout}{result.stderr}")
for name in ("candidates.tsv", "scan-set.tsv", "associations.tsv"):
    require((staged / name).read_bytes() == (reverse_stage / name).read_bytes(),
            f"{name} depends on discovery/row order")


def expect_stage_failure(label: str, mutate) -> None:
    case = fix / f"bad-stage-{label}"
    shutil.copytree(artifacts, case, symlinks=True)
    mutate(case)
    out = fix / f"bad-stage-out-{label}"
    result = invoke_stage(case, out)
    require(result.returncode != 0, f"stager accepted {label}")
    require(not out.exists(), f"failed stage {label} published a partial output")


def provenance_paths(root_path: pathlib.Path) -> list[pathlib.Path]:
    return sorted(root_path.rglob("candidate-provenance.tsv"))


expect_stage_failure("missing", lambda path: provenance_paths(path)[0].unlink())
expect_stage_failure("surplus", lambda path: shutil.copytree(
    provenance_paths(path)[0].parent, path / "ninth" / "nested" / "extra"))


def replace_candidate_with_symlink(path: pathlib.Path) -> None:
    provenances = provenance_paths(path)
    binary = next(provenances[0].parent.glob("unstripped/*"))
    # Windows maps the fixture's read-only mode to FILE_ATTRIBUTE_READONLY,
    # which must be cleared before unlink; Unix only needs a writable parent.
    binary.chmod(0o700)
    binary.unlink()
    target = provenances[1].parent / "unstripped" / (
        "codebase-memory-mcp.exe" if "windows" in str(provenances[1])
        else "codebase-memory-mcp"
    )
    binary.symlink_to(target)


expect_stage_failure("symlink", replace_candidate_with_symlink)


def tamper_candidate(path: pathlib.Path) -> None:
    candidate = next(provenance_paths(path)[0].parent.glob("stripped/*"))
    candidate.chmod(0o700)
    candidate.write_bytes(b"tampered")


expect_stage_failure("tamper", tamper_candidate)


def target_provenance(path: pathlib.Path, target: str) -> pathlib.Path:
    return next(p for p in provenance_paths(path) if manifest(p)[1][0]["target"] == target)


def add_windows_unstripped(path: pathlib.Path, *, with_binary: bool = True) -> None:
    # A well-formed extra row with its own distinct bytes: only the per-platform
    # form set can reject it. Without its binary (a phantom row) the artifact
    # inventory still matches, so the form-set check is the only guard.
    provenance = target_provenance(path, "windows-amd64")
    meta, rows = manifest(provenance)
    data = candidate_bytes("windows-amd64", "unstripped")
    if with_binary:
        binary = provenance.parent / "unstripped" / "codebase-memory-mcp.exe"
        binary.parent.mkdir()
        binary.write_bytes(data)
    extra = dict(rows[0], variant="unstripped", relative_path="unstripped/codebase-memory-mcp.exe",
                 pre_sign_sha256=digest(data), sha256=digest(data), size=len(data), transform="copy")
    provenance.chmod(0o600)
    write_tsv(provenance, meta["marker"][2:], {}, FIELDS, [extra, *rows])


def drop_darwin_locals(path: pathlib.Path) -> None:
    provenance = target_provenance(path, "darwin-arm64")
    meta, rows = manifest(provenance)
    provenance.chmod(0o600)
    write_tsv(provenance, meta["marker"][2:], {}, FIELDS,
              [row for row in rows if row["variant"] != "locals-stripped"])


expect_stage_failure("windows-unstripped", add_windows_unstripped)
expect_stage_failure("windows-phantom-unstripped-row",
                     lambda path: add_windows_unstripped(path, with_binary=False))
expect_stage_failure("darwin-without-locals", drop_darwin_locals)


ISOLATING_ENGINE = ("APEX", "6.849", "20261204")


def result_rows(classifications: dict[tuple[str, str], str], *, shuffle: bool = False) -> list[dict[str, object]]:
    rows = []
    for row in candidates:
        classification = classifications[row["target"], row["variant"]]
        clean = classification == "clean"
        microsoft_flag = classification == "microsoft-ml"
        detections = isolated_evidence = ""
        if microsoft_flag:
            detections = "Microsoft|malicious|Trojan:Win32/Wacatac.B!ml|1.1.1|20260813"
        elif classification == "isolated":
            engine, version, defs = ISOLATING_ENGINE
            detections = f"{engine}|malicious|Malicious|{version}|{defs}"
            siblings = sorted(
                c["scan_path"] for c in candidates
                if c["target"] == row["target"] and c["scan_path"] != row["scan_path"]
            )
            isolated_evidence = ";".join(
                [f"{engine}|{version}|{defs}"] + [f"{s}=undetected" for s in siblings]
            )
        rows.append({
            "scan_path": row["scan_path"], "sha256": row["sha256"], "size": row["size"],
            "association_count": 1, "completed_engines": 71, "total_engines": 71,
            "malicious": 0 if clean else 1, "suspicious": 0,
            "analysis_id": "analysis-" + row["sha256"][:24],
            "microsoft_category": "malicious" if microsoft_flag else "undetected",
            "microsoft_result": "Trojan:Win32/Wacatac.B!ml" if microsoft_flag else "",
            "policy_classification": classification,
            "microsoft_engine_version": "1.1.1", "microsoft_engine_update": "20260813",
            "virustotal_url": "https://www.virustotal.com/gui/file/" + row["sha256"] + "/detection",
            "detections": detections, "isolated_evidence": isolated_evidence,
        })
    if shuffle:
        random.Random(8675309).shuffle(rows)
    return rows


def write_results(path: pathlib.Path, rows: list[dict[str, object]]) -> None:
    write_tsv(path, "cbm-virustotal-results-v3", {
        "scan_objects": 24, "associations": 24, "min_engines_policy": 50,
        "min_completed_engines": 71, "max_completed_engines": 71,
    }, RESULT_FIELDS, rows)


# A key is one product's verdicts in ITS preference order (target_order). Two
# tolerated classifications per form give 2^3 linux, 2^4 darwin and 2^2
# windows combinations. Each selector round hands every platform family's
# targets the next combinations of that family's table, so TRUTH_ROUNDS
# rounds cover every family's table EXHAUSTIVELY (darwin: 2 targets x 8).
TOLERATED = ("clean", "microsoft-ml")
FAMILY_TARGETS = {
    family: [target for target in TARGETS if target.split("-", 1)[0] == family]
    for family in FORMS
}
TRUTH_KEYS = {
    family: list(itertools.product(TOLERATED, repeat=len(forms)))
    for family, forms in FORMS.items()
}
TRUTH_ROUNDS = max(len(TRUTH_KEYS[family]) // len(targets)
                   for family, targets in FAMILY_TARGETS.items())


def round_keys(round_index: int) -> dict[str, tuple[str, ...]]:
    keys = {}
    for family, targets in FAMILY_TARGETS.items():
        table = TRUTH_KEYS[family]
        for position, target in enumerate(targets):
            keys[target] = table[(round_index * len(targets) + position) % len(table)]
    return keys


covered = {family: set() for family in FORMS}
for round_index in range(TRUTH_ROUNDS):
    for target, key in round_keys(round_index).items():
        covered[target.split("-", 1)[0]].add(key)
require(all(covered[family] == set(TRUTH_KEYS[family]) for family in FORMS),
        "the truth-table rounds do not cover every family's combinations")


def expected_choice(target: str, key: tuple[str, ...]) -> tuple[str, str]:
    """Return (selected_variant, decision) for a key in target_order(target)."""
    order = target_order(target)
    by_variant = dict(zip(order, key))
    clean = [v for v in order if by_variant[v] == "clean"]
    if not clean:
        return "stripped", "stripped-all-candidates-microsoft-ml"
    chosen = clean[0]
    if chosen == "stripped":
        return "stripped", "stripped-preferred"
    others = "-".join(f"{v}:{by_variant[v]}" for v in order if v != chosen)
    return chosen, f"{chosen}-clean-after-{others}"


# The oracle is pinned to literal decisions, so it cannot drift together with
# the selector it checks.
for oracle_target, oracle_key, oracle_want in (
    ("darwin-arm64", ("microsoft-ml", "clean", "clean", "clean"),
     ("locals-stripped", "locals-stripped-clean-after-stripped:microsoft-ml-debug-stripped:clean-unstripped:clean")),
    ("darwin-arm64", ("microsoft-ml", "microsoft-ml", "microsoft-ml", "clean"),
     ("unstripped", "unstripped-clean-after-stripped:microsoft-ml-locals-stripped:microsoft-ml-debug-stripped:microsoft-ml")),
    ("windows-arm64", ("microsoft-ml", "clean"),
     ("debug-stripped", "debug-stripped-clean-after-stripped:microsoft-ml")),
    ("windows-arm64", ("microsoft-ml", "microsoft-ml"),
     ("stripped", "stripped-all-candidates-microsoft-ml")),
    ("linux-arm64", ("microsoft-ml", "microsoft-ml", "clean"),
     ("unstripped", "unstripped-clean-after-stripped:microsoft-ml-debug-stripped:microsoft-ml")),
):
    require(expected_choice(oracle_target, oracle_key) == oracle_want,
            f"truth-table oracle drifted for {oracle_target} {oracle_key}")


def selection_rows(directory: pathlib.Path) -> tuple[dict[str, str], list[dict[str, str]]]:
    return manifest(directory / "release-selection.tsv")


EVIDENCE_SUFFIXES = ("sha256", "scan_path", "classification", "analysis_id", "virustotal_url")


def build_containers(directory: pathlib.Path, rows: list[dict[str, str]]) -> dict[str, bytes]:
    """All 14 canonical containers carrying exactly each target's selected
    bytes; eligible MCPBs repeat the matching selected bytes."""
    payload = {row["target"]: candidate_data[row["target"], row["selected_variant"]] for row in rows}
    for name in ARCHIVES:
        target = next(target for target in TARGETS if name.startswith(f"codebase-memory-mcp-{target}."))
        destination = directory / target / ("mcpb" if name.endswith(".mcpb") else "archive") / name
        destination.parent.mkdir(parents=True, exist_ok=True)
        binary_name = "codebase-memory-mcp.exe" if target.startswith("windows-") else "codebase-memory-mcp"
        member = f"server/{binary_name}" if name.endswith(".mcpb") else binary_name
        if name.endswith((".zip", ".mcpb")):
            with zipfile.ZipFile(destination, "w") as handle:
                info = zipfile.ZipInfo(member)
                info.create_system = 3
                permissions = 0o755 if not target.startswith("windows-") else 0o644
                info.external_attr = (stat.S_IFREG | permissions) << 16
                handle.writestr(info, payload[target])
        else:
            with tarfile.open(destination, "w:gz") as handle:
                info = tarfile.TarInfo(member)
                info.size = len(payload[target])
                info.mode = 0o755
                handle.addfile(info, io.BytesIO(payload[target]))
    return payload


# Exhaustive truth table, one selector run per round, each reconciled by the
# verifier against its own 14 containers: the verifier re-derives the policy,
# so it must agree with the selector on EVERY combination. Round 0 (every
# family's first combination is all clean) is the selection the negative
# checks below build on.
for round_index in range(TRUTH_ROUNDS):
    keys = round_keys(round_index)
    round_classes: dict[tuple[str, str], str] = {}
    for target, key in keys.items():
        for variant, classification in zip(target_order(target), key):
            round_classes[target, variant] = classification
    results_file = fix / f"vt-results-{round_index}.tsv"
    write_results(results_file, result_rows(round_classes, shuffle=True))
    out = fix / ("selected" if round_index == 0 else f"selected-round-{round_index}")
    result = run(select_tool, "--candidates", staged / "candidates.tsv",
                 "--objects-dir", staged / "objects", "--out-dir", out,
                 "--results", results_file)
    require(result.returncode == 0,
            f"valid truth-table round {round_index} rejected: {result.stdout}{result.stderr}")
    smeta, round_rows = selection_rows(out)
    require(smeta["marker"] == "# cbm-release-selection-v2", "selection marker changed")
    require(smeta.get("policy") == "virustotal-v3", "scanned selection policy not recorded")
    require(smeta.get("candidates") == str(CANDIDATE_COUNT), "selection candidate count not bound")
    require([row["target"] for row in round_rows] == list(TARGETS), "selection order is not canonical")
    for row in round_rows:
        target = row["target"]
        want_variant, want_decision = expected_choice(target, keys[target])
        require(row["selected_variant"] == want_variant,
                f"round {round_index}: truth-table decision wrong for {target} {keys[target]}")
        require(row["decision"] == want_decision,
                f"round {round_index}: decision reason wrong for {target}: {row['decision']!r}")
        chosen = next(c for c in candidates if c["target"] == target and c["variant"] == want_variant)
        path = out / "selected" / target / ("codebase-memory-mcp.exe" if target.startswith("windows-") else "codebase-memory-mcp")
        require(path.read_bytes() == candidate_data[target, want_variant], f"wrong selected bytes for {target}")
        require(row["selected_sha256"] == chosen["sha256"], f"selection hash wrong for {target}")
        for variant in VARIANTS:
            cells = [row[f"{variant.replace('-', '_')}_{suffix}"] for suffix in EVIDENCE_SUFFIXES]
            if variant in target_variants(target):
                require(all(cells), f"{target} {variant}: evidence cells missing")
                require(cells[2] == round_classes[target, variant],
                        f"{target} {variant}: classification not carried into the evidence")
            else:
                require(not any(cells), f"{target} has evidence for a form it does not have: {variant}")
    round_archives = fix / ("containers" if round_index == 0 else f"containers-round-{round_index}")
    round_payload = build_containers(round_archives, round_rows)
    result = run(verify_tool, "--selection", out / "release-selection.tsv",
                 "--archive-dir", round_archives)
    require(result.returncode == 0,
            f"round {round_index}: exact canonical containers rejected: {result.stdout}{result.stderr}")
    if round_index == 0:
        selected, selections, classes, first_keys = out, round_rows, round_classes, keys
        archives, archive_for = round_archives, round_payload

# Same logical results in canonical/reverse order produce identical evidence.
ordered_results = fix / "ordered-results.tsv"
write_results(ordered_results, result_rows(classes, shuffle=False))
selected_ordered = fix / "selected-ordered"
result = run(select_tool, "--candidates", staged / "candidates.tsv",
             "--objects-dir", staged / "objects", "--out-dir", selected_ordered,
             "--results", ordered_results)
require(result.returncode == 0, "canonical-order results unexpectedly rejected")
require((selected / "release-selection.tsv").read_bytes() ==
        (selected_ordered / "release-selection.tsv").read_bytes(),
        "selection evidence depends on VT result row order")

# Default policy is explicit dry-run evidence, not a fake clean result.
defaulted = fix / "default-selected"
result = run(select_tool, "--candidates", staged / "candidates.tsv",
             "--objects-dir", staged / "objects", "--out-dir", defaulted,
             "--default-stripped")
require(result.returncode == 0, f"default-stripped dry-run rejected: {result.stdout}{result.stderr}")
dmeta, drows = selection_rows(defaulted)
require(dmeta.get("policy") == "unscanned-dry-run", "default policy is not visibly marked unscanned")
require(all(row["selected_variant"] == "stripped" and
            all(row[f"{variant.replace('-', '_')}_classification"] ==
                ("unscanned-dry-run" if variant in target_variants(row["target"]) else "")
                for variant in VARIANTS)
            for row in drows),
        "default policy does not bind every target to visibly unscanned stripped bytes")


def expect_select_failure(label: str, mutate) -> None:
    rows = result_rows({key: "clean" for key in candidate_data})
    mutate(rows)
    evidence = fix / f"bad-results-{label}.tsv"
    write_results(evidence, rows)
    out = fix / f"bad-selected-{label}"
    result = run(select_tool, "--candidates", staged / "candidates.tsv",
                 "--objects-dir", staged / "objects", "--out-dir", out,
                 "--results", evidence)
    require(result.returncode != 0, f"selector accepted {label}")
    require(not out.exists(), f"failed selection {label} published partial output")


expect_select_failure("hard", lambda rows: rows[0].update(policy_classification="hard"))
expect_select_failure("incomplete", lambda rows: rows[0].update(completed_engines=49))
expect_select_failure("missing", lambda rows: rows.pop())
expect_select_failure("surplus", lambda rows: rows.append(dict(rows[0], analysis_id="extra-analysis")))
expect_select_failure("tampered-hash", lambda rows: rows[0].update(sha256="0" * 64))
expect_select_failure("cross-target", lambda rows: (
    rows[0].update(scan_path=rows[2]["scan_path"], sha256=rows[2]["sha256"], size=rows[2]["size"]),
    rows[2].update(scan_path=candidates[0]["scan_path"], sha256=candidates[0]["sha256"], size=candidates[0]["size"]),
))

# Policy cbm-vt-candidate-selection-v2: the release's one "isolated" candidate,
# in ANY position of its product's order, is never shipped; the first clean
# form in the fixed order ships instead, and the evidence keeps the verdict.
ISOLATED_STRIPPED_DECISION = {
    "linux-amd64": "debug-stripped-clean-after-stripped:isolated-unstripped:clean",
    "darwin-amd64": "locals-stripped-clean-after-stripped:isolated-debug-stripped:clean-unstripped:clean",
    "windows-amd64": "debug-stripped-clean-after-stripped:isolated",
}
for iso_target, stripped_decision in ISOLATED_STRIPPED_DECISION.items():
    for position in target_order(iso_target):
        iso_classes = {key: "clean" for key in candidate_data}
        iso_classes[iso_target, position] = "isolated"
        iso_results = fix / f"isolated-{iso_target}-{position}.tsv"
        write_results(iso_results, result_rows(iso_classes))
        iso_out = fix / f"isolated-selected-{iso_target}-{position}"
        result = run(select_tool, "--candidates", staged / "candidates.tsv",
                     "--objects-dir", staged / "objects", "--out-dir", iso_out,
                     "--results", iso_results)
        label = f"isolated {iso_target} {position}"
        require(result.returncode == 0,
                f"{label} must not block selection: {result.stdout}{result.stderr}")
        _, iso_rows = selection_rows(iso_out)
        product = next(row for row in iso_rows if row["target"] == iso_target)
        want = next(variant for variant in target_order(iso_target) if variant != position)
        require(product["selected_variant"] == want,
                f"{label}: expected {want}, selected {product['selected_variant']}")
        require(product[f"{position.replace('-', '_')}_classification"] == "isolated",
                f"{label}: the selection evidence must keep the isolated verdict")
        want_decision = stripped_decision if position == "stripped" else "stripped-preferred"
        require(product["decision"] == want_decision,
                f"{label}: decision reason wrong: {product['decision']!r}")


def expect_isolated_failure(label: str, updates: dict[tuple[str, str], str], mutate=lambda rows: None) -> None:
    iso_classes = {key: "clean" for key in candidate_data}
    iso_classes.update(updates)
    rows = result_rows(iso_classes)
    mutate(rows)
    evidence = fix / f"bad-isolated-{label}.tsv"
    write_results(evidence, rows)
    out = fix / f"bad-isolated-selected-{label}"
    result = run(select_tool, "--candidates", staged / "candidates.tsv",
                 "--objects-dir", staged / "objects", "--out-dir", out,
                 "--results", evidence)
    require(result.returncode != 0, f"selector accepted {label}")
    require(not out.exists(), f"failed selection {label} published partial output")


def isolated_row(rows: list[dict[str, object]]) -> dict[str, object]:
    return next(row for row in rows if row["policy_classification"] == "isolated")


MAC_UNSTRIPPED = {("darwin-amd64", "unstripped"): "isolated"}
expect_isolated_failure("sibling-microsoft-ml",
                        {**MAC_UNSTRIPPED, ("darwin-amd64", "locals-stripped"): "microsoft-ml"})
expect_isolated_failure("two-isolated",
                        {**MAC_UNSTRIPPED, ("linux-amd64", "unstripped"): "isolated"})
expect_isolated_failure("other-engine", MAC_UNSTRIPPED, lambda rows: isolated_row(rows).update(
    isolated_evidence=str(isolated_row(rows)["isolated_evidence"]).replace("APEX|", "OtherAV|", 1)))
expect_isolated_failure("other-definitions", MAC_UNSTRIPPED, lambda rows: isolated_row(rows).update(
    isolated_evidence=str(isolated_row(rows)["isolated_evidence"]).replace("|20261204;", "|20261203;", 1)))
expect_isolated_failure("missing-sibling", MAC_UNSTRIPPED, lambda rows: isolated_row(rows).update(
    isolated_evidence=str(isolated_row(rows)["isolated_evidence"]).rsplit(";", 1)[0]))
# A sibling from another product: the evidence must name exactly this
# product's other forms, no more.
expect_isolated_failure("foreign-sibling", MAC_UNSTRIPPED, lambda rows: isolated_row(rows).update(
    isolated_evidence=str(isolated_row(rows)["isolated_evidence"]) + ";" +
    next(c["scan_path"] for c in candidates if c["target"] == "darwin-arm64") + "=undetected"))
expect_isolated_failure("sibling-detected", MAC_UNSTRIPPED, lambda rows: isolated_row(rows).update(
    isolated_evidence=str(isolated_row(rows)["isolated_evidence"]).replace("=undetected", "=malicious", 1)))
# Consistent in every other respect (the evidence names the same engine and
# definitions), so only the "not Microsoft" rule can reject it.
expect_isolated_failure("microsoft-engine", MAC_UNSTRIPPED, lambda rows: isolated_row(rows).update(
    detections="Microsoft|malicious|Trojan:Win32/Emotet|1.1.1|20260813",
    isolated_evidence=str(isolated_row(rows)["isolated_evidence"]).replace(
        "APEX|6.849|20261204", "Microsoft|1.1.1|20260813", 1)))
expect_isolated_failure("no-evidence", MAC_UNSTRIPPED, lambda rows: isolated_row(rows).update(
    isolated_evidence=""))

# The 14 canonical containers of every truth-table round were reconciled by
# the verifier above; round 0's (`archives`) are the base for the negatives.


def expect_verify_failure(label: str, mutate) -> None:
    case = fix / f"bad-containers-{label}"
    shutil.copytree(archives, case)
    mutate(case)
    result = run(verify_tool, "--selection", selected / "release-selection.tsv",
                 "--archive-dir", case)
    require(result.returncode != 0, f"archive verifier accepted {label}")


expect_verify_failure("missing", lambda path: next(path.rglob("*.mcpb")).unlink())


# The verifier re-derives the policy from the selection alone. These rewrite
# the round-0 truth-table selection (whose containers are the ones built
# above) on an all-clean product, so the ONLY thing that differs is the
# rewritten cells: one isolated non-shipped form is accepted (positive
# controls), shipping an isolated form, carrying two, or evidence that does
# not match the product's form set is rejected.
CLEAN_PRODUCT = {"linux": "linux-amd64", "darwin": "darwin-amd64", "windows": "windows-amd64"}
for clean_product in CLEAN_PRODUCT.values():
    require(set(first_keys[clean_product]) == {"clean"},
            f"round 0 must leave {clean_product} all clean for the verifier rewrites")


def verify_rewritten(label: str, target: str, rewrite) -> subprocess.CompletedProcess:
    source = selected / "release-selection.tsv"
    lines = source.read_text().splitlines(keepends=True)
    header_index = next(i for i, line in enumerate(lines) if line.startswith("target\t"))
    header = lines[header_index].rstrip("\n").split("\t")
    rows = [dict(zip(header, line.rstrip("\n").split("\t"))) for line in lines[header_index + 1:]]
    rewrite(next(row for row in rows if row["target"] == target))
    rewritten = fix / f"selection-{label}.tsv"
    rewritten.write_text("".join(lines[:header_index + 1]) +
                         "".join("\t".join(row[field] for field in header) + "\n" for row in rows))
    return run(verify_tool, "--selection", rewritten, "--archive-dir", archives)


result = verify_rewritten("one-isolated", CLEAN_PRODUCT["linux"],
                          lambda row: row.update(unstripped_classification="isolated"))
require(result.returncode == 0,
        f"one isolated non-shipped form must verify: {result.stdout}{result.stderr}")
result = verify_rewritten("one-isolated-locals", CLEAN_PRODUCT["darwin"],
                          lambda row: row.update(locals_stripped_classification="isolated"))
require(result.returncode == 0,
        f"an isolated macOS locals-stripped form must verify: {result.stdout}{result.stderr}")
result = verify_rewritten("ships-isolated", CLEAN_PRODUCT["linux"],
                          lambda row: row.update(stripped_classification="isolated"))
require(result.returncode != 0 and "contradicts the policy truth table" in result.stderr,
        f"a selection shipping an isolated form must be rejected: {result.stdout}{result.stderr}")
result = verify_rewritten("two-isolated", CLEAN_PRODUCT["linux"], lambda row: row.update(
    unstripped_classification="isolated", debug_stripped_classification="isolated"))
require(result.returncode != 0 and "more than one isolated candidate" in result.stderr,
        f"two isolated forms must be rejected: {result.stdout}{result.stderr}")
result = verify_rewritten("windows-unstripped-evidence", CLEAN_PRODUCT["windows"],
                          lambda row: row.update(unstripped_classification="clean"))
require(result.returncode != 0 and "evidence for a form" in result.stderr,
        f"evidence for a Windows unstripped form must be rejected: {result.stdout}{result.stderr}")
result = verify_rewritten("darwin-without-locals", CLEAN_PRODUCT["darwin"], lambda row: row.update(
    **{f"locals_stripped_{suffix}": "" for suffix in EVIDENCE_SUFFIXES}))
require(result.returncode != 0,
        f"a macOS selection without locals-stripped evidence must be rejected: {result.stdout}{result.stderr}")
expect_verify_failure("surplus", lambda path: (path / "surplus.zip").write_bytes(b"not allowed"))


def mutate_zip(path: pathlib.Path) -> None:
    archive = next(path.rglob("codebase-memory-mcp-windows-amd64.zip"))
    with zipfile.ZipFile(archive, "w") as handle:
        handle.writestr("codebase-memory-mcp.exe", b"mutated-selected-binary")


expect_verify_failure("mutation", mutate_zip)


def remove_unix_executable_mode(path: pathlib.Path) -> None:
    archive = next(path.rglob("codebase-memory-mcp-darwin-arm64.mcpb"))
    with zipfile.ZipFile(archive, "r") as handle:
        entries = [(info, handle.read(info)) for info in handle.infolist()]
    with zipfile.ZipFile(archive, "w") as handle:
        for info, payload in entries:
            if info.filename == "server/codebase-memory-mcp":
                info.create_system = 3
                info.external_attr = (stat.S_IFREG | 0o644) << 16
            handle.writestr(info, payload)


expect_verify_failure("unix-executable-mode", remove_unix_executable_mode)


def wrong_target(path: pathlib.Path) -> None:
    archive = next(path.rglob("codebase-memory-mcp-linux-amd64.tar.gz"))
    with tarfile.open(archive, "w:gz") as handle:
        data = archive_for["linux-arm64"]
        info = tarfile.TarInfo("codebase-memory-mcp")
        info.size = len(data)
        handle.addfile(info, io.BytesIO(data))


expect_verify_failure("wrong-target", wrong_target)

print("PASS: exact candidate staging, exhaustive VT truth table, fail-closed selection, deterministic evidence, dry-run marking, and 14-container reconciliation")
PY
