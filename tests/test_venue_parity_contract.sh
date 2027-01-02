#!/usr/bin/env bash
# Venue-parity contract: "a venue may PROVISION a machine; only a CANONICAL leg
# script may EXERCISE the product."
#
# Why this exists: smoke ran on THREE harnesses until 2026-07-26 — local CI and
# PR CI shared the wrappers while _smoke.yml carried a hand-copied YAML
# reimplementation (no env sandbox, no user-PATH guard, fixed port); the soak
# sequence existed as six hand-synced YAML step pairs; the arm64 sanitizer
# flags lived inline in _test.yml where the local venue could not see them.
# Each drift was invisible until a release-only leg went red. This contract
# makes the drift itself the failure: every `run:` step in every VENUE workflow
# is walked line by line, and each line must classify as provisioning, artifact
# plumbing, or a call to a canonical leg entry — an unclassifiable line is a
# red build naming the file, line and remedy. It runs as Step 0j of
# scripts/test.sh, i.e. inside every venue it polices.
#
# Layers:
#   1. FORBIDDEN markers — hard failures in ANY workflow (inline fixture
#      serving, direct smoke-test.sh/soak-test.sh calls, inline ACL code).
#   2. Whitelist walk — every run-step line in the VENUE workflows classified.
#   3. REQUIRED markers — the unification itself must stay referenced.
#   4. Local venues — docker-compose services and the VM scripts must route
#      through the same canonical entries.
#   5. Interface probes — every entry must answer --help (exit 0, "Usage:")
#      and reject unknown flags with exit 2 + "Please consult --help." so an
#      agent can always discover exactly what a run will do.
#   6. Sanitizer runtime defaults — scripts/test.sh, not each venue, sets the
#      ASan options every lane runs with (stack-use-after-return stays off
#      unless a lane asks for it explicitly, as test-diag does).
#
# Usage: tests/test_venue_parity_contract.sh [repo-root]   (root override so
# the suite can prove the contract FAILS on a violation, not just passes;
# layers 5 and 6 run only against the real repo root).

set -euo pipefail

ROOT="${1:-$(cd "$(dirname "$0")/.." && pwd)}"

python3 - "$ROOT" <<'PYEOF'
from __future__ import annotations

import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1])
workflows = root / ".github" / "workflows"

failures: list[str] = []

# ── The canonical leg entries (the ONLY product-exercising calls allowed) ──
CANONICAL = re.compile(
    # fuzz.sh and memwaste.sh own their legs end to end (build, corpus/binary,
    # artifact paths, exit code), exactly as soak-legs.sh owns the soak — the
    # venue passes shape flags and collects the report, nothing more.
    r"scripts/(test|build|lint|clean|smoke-local|soak-legs|smoke-invariants"
    r"|package-release|fuzz|memwaste)\.sh"
    r"|test-infrastructure/vm/vm-smoke\.sh"
    r"|scripts/ci/[a-z0-9-]+\.(sh|ps1|py)"
    r"|scripts/security-[a-z0-9-]+\.sh"
    r"|scripts/gen-third-party-notices\.sh"
    r"|scripts/check-no-test-skips\.sh"
    r"|scripts/check-lsp-originality\.sh"
    r"|scripts/test-windows\.ps1"
    r"|pkg/glama/verify\.sh"
)

# ── Layer 1: forbidden in ANY workflow (the known drift signatures) ──
FORBIDDEN = [
    (re.compile(r"http\.server"),
     "inline fixture server — smoke-local.sh / vm-smoke.sh own serving"),
    (re.compile(r"SMOKE_DOWNLOAD_URL|SMOKE_UPDATE_FIXTURE_DIR"),
     "fixture-server env is wrapper-owned; pass CBM_SMOKE_ARTIFACT_DIR instead"),
    (re.compile(r"scripts/smoke-test\.sh"),
     "smoke-test.sh must be reached through smoke-local.sh / vm-smoke.sh"),
    (re.compile(r"scripts/soak-test\.sh"),
     "soak-test.sh must be reached through scripts/soak-legs.sh"),
    (re.compile(r"scripts/run-tests-parallel\.sh"),
     "the parallel harness must be reached through scripts/test.sh"),
    (re.compile(r"AddAccessRule|SetAccessRuleProtection"),
     "inline ACL construction — call scripts/ci/new-protected-temp-root.ps1"),
]

# ── Layer 2: the whitelist walk over VENUE workflows ──
VENUE_WORKFLOWS = [
    "pr.yml", "dry-run.yml", "release.yml", "nightly-soak.yml",
    "_test.yml", "_smoke.yml", "_soak.yml", "_build.yml", "_lint.yml",
    "smoke.yml", "_memwaste.yml",
]

# Provisioning / plumbing commands a venue may run (first word of a line).
ALLOWED_CMDS = {
    # package + toolchain provisioning
    "sudo", "apt-get", "brew", "wget", "curl", "git", "cmake", "freshclam",
    "clamscan", "systemctl",
    # shell + env plumbing
    "echo", "printf", "export", "cd", "set", "source", "eval", "env",
    "if", "then", "else", "elif", "fi", "for", "while", "until", "do", "done",
    "case", "esac", "break", "continue", "return", "shift", "read", "local",
    "trap", "exit", "true", "ccache",
    # file/artifact plumbing
    "chmod", "mkdir", "cp", "mv", "rm", "tar", "unzip", "zip", "test",
    "[", "[[", "sha256sum", "shasum", "cygpath", "mktemp", "ls", "cat",
    "grep", "sed", "tee", "jq", "tr", "find", "file", "basename", "dirname",
    # CI plumbing
    "gh", "python3", "node", "codesign", "xcrun", "command", "awk",
}
# Per-file additions: _build.yml packages artifacts (make/strip are packaging
# steps, not test legs) and drives npm for the UI build; release.yml pushes finished artifacts to registries after
# every product-exercising gate already ran; the brew tap smoke installs the
# released formula.
ALLOWED_EXTRA = {
    "_build.yml": {"make", "npm", "strip", "install_name_tool", "otool", "ldd"},
    # The npm-wrapper failure-handling test is its own leg (package.json's test
    # script is its entry). RECORDED gap: it has no local-ladder equivalent.
    "_test.yml": {"npm"},
    "release.yml": {"npm", "pip", "pip3", "twine", "python", "make",
                    "./mcp-publisher"},
    "_smoke.yml": {"codebase-memory-mcp"},  # brew-installed CLI version check
}
# Steps that are scanners/data-generators with inherently inline bodies, keyed
# "<file>:<step name>". Additions here are DELIBERATE holes — keep tiny.
EXEMPT_STEPS = {
    "_smoke.yml:Windows Defender scan",   # AV cmdlet exit-code interpretation
    "_smoke.yml:Compute matrices",        # pure JSON matrix data + jq
    "_test.yml:Compute matrices",
    "_test.yml:Compute shard matrix",
}

def classify_line(line: str, allowed: set[str]) -> bool:
    s = line.strip()
    if not s or s.startswith("#"):
        return True
    # Continuation fragments, closers, pipes into plumbing, pure data.
    if s in {"|", "&&", "||", "}", "{", ")", "fi", "done", "esac", "then", "else"}:
        return True
    if s.startswith(("| ", "|| ", "&& ", ")")):
        return True
    first = s.split()[0]
    # Direct test-runner EXECUTION (first token) — building it as a make
    # target is packaging; running it bypasses scripts/test.sh.
    if re.match(r'^"?[\w./-]*test-runner(\.exe)?"?$', first):
        return False
    # VAR=... — a pure assignment, a command-substitution value (classify the
    # substituted command), or an env-prefixed command (classify the command).
    m = re.match(r"^[A-Za-z_][A-Za-z0-9_]*=(.*)$", s)
    if m:
        value = m.group(1).strip()
        if value.startswith("$("):
            s = value[2:].strip()
            if not s:
                return True
        else:
            tokens = value.split(None, 1)
            if len(tokens) == 2 and re.match(r"^[\w./-]+$", tokens[0]):
                s = tokens[1].strip()  # env-prefix form: VAR=x cmd ...
            else:
                return True            # plain assignment (any value shape)
        first = s.split()[0]
    if first in {"bash", "sh", "pwsh", "powershell", "powershell.exe", "&"}:
        # interpreter prefix: the thing being run must itself be canonical
        return bool(CANONICAL.search(s))
    if CANONICAL.search(s):
        return True
    # data fragments: quoted strings, JSON, heredoc bodies, YAML-ish keys
    if re.match(r"""^["'\[{$(-]""", s) or s.endswith(("\\", "'", '"')):
        return True
    return first in allowed

def walk_runs(path: pathlib.Path):
    """Yield (step_name, line_number, line) for every run:-block line.
    Indentation state machine over our own consistently-styled workflows —
    an unrecognized run: form is itself a contract failure. Heredoc bodies
    are opaque data (the OPENER line still gets classified)."""
    name = "?"
    lines = path.read_text().splitlines()
    i = 0
    while i < len(lines):
        raw = lines[i]
        m = re.match(r"^(\s*)- name:\s*(.+?)\s*$", raw)
        if m:
            name = m.group(2)
        m = re.match(r"^(\s*)run:\s*(.*)$", raw)
        if m:
            indent, rest = len(m.group(1)), m.group(2)
            if rest and rest not in {"|", "|-", ">-", ">"}:
                yield name, i + 1, rest          # single-line run
            elif rest in {">-", ">"}:
                failures.append(f"{path.name}:{i+1}: folded run: style — use `run: |`")
            else:                                 # block scalar
                i += 1
                heredoc = None
                while i < len(lines):
                    body = lines[i]
                    if heredoc is not None:
                        if body.strip() == heredoc:
                            heredoc = None
                        i += 1
                        continue
                    if body.strip() and (len(body) - len(body.lstrip())) <= indent:
                        i -= 1
                        break
                    hd = re.search(r"<<-?\s*['\"]?(\w+)['\"]?", body)
                    if hd:
                        heredoc = hd.group(1)
                    yield name, i + 1, body
                    i += 1
        i += 1

seen = 0
for path in sorted(workflows.glob("*.yml")):
    text = path.read_text()
    seen += 1
    for number, line in enumerate(text.splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith("#"):
            continue
        for pattern, why in FORBIDDEN:
            if pattern.search(stripped):
                failures.append(
                    f"{path.name}:{number}: forbidden `{pattern.pattern}` — {why}\n"
                    f"      {stripped}")

for wf in VENUE_WORKFLOWS:
    path = workflows / wf
    if not path.exists():
        failures.append(f"{wf}: venue workflow missing — update the contract "
                        f"if it was deliberately renamed/retired")
        continue
    allowed = ALLOWED_CMDS | ALLOWED_EXTRA.get(wf, set())
    continued = False
    for step, number, line in walk_runs(path):
        # A line following a backslash-continued line is that command's
        # argument tail, not a new command — plumbing by association.
        was_continued, continued = continued, line.rstrip().endswith("\\")
        if was_continued:
            continue
        if f"{wf}:{step}" in EXEMPT_STEPS:
            continue
        if not classify_line(line, allowed):
            failures.append(
                f"{wf}:{number}: unclassifiable in step '{step}' — a venue may "
                f"provision, plumb artifacts, or call a canonical leg script; "
                f"anything else belongs INSIDE a scripts/ entry\n"
                f"      {line.strip()}")

# ── Layer 3: the unification must stay referenced ──
REQUIRED = [
    ("_smoke.yml", r"vm-smoke\.sh", "the Windows smoke legs run the shared wrapper"),
    ("_smoke.yml", r"scripts/smoke-local\.sh", "the unix smoke legs run the shared wrapper"),
    ("_soak.yml", r"scripts/soak-legs\.sh", "the soak sequence lives in the canonical entry"),
    ("_soak.yml", r"scripts/ci/new-protected-temp-root\.ps1", "Windows soak uses the shared temp root"),
    ("_test.yml", r"scripts/ci/new-protected-temp-root\.ps1", "Windows tests use the shared temp root"),
    ("_test.yml", r"scripts/test\.sh", "the test legs run the canonical entry"),
    ("pr.yml", r"vm-smoke\.sh", "PR CI smokes through the shared wrapper"),
    ("_build.yml", r"scripts/package-release\.sh",
     "release archives are produced by the canonical packaging entry"),
]
for name, pattern, why in REQUIRED:
    path = workflows / name
    if path.exists() and not re.search(pattern, path.read_text()):
        failures.append(f"{name}: missing required `{pattern}` — {why}")

# glibc floor (#2486; contract shape from #2573): the standard Linux release
# binaries, amd64 AND arm64, build inside ONE ubuntu:22.04 image pinned by
# digest; the composition gate is told that image's floor; the PR leg builds in
# the same image with the same floor, and the release smoke runs the built
# binary in a plain container of that image. A tag, a second digest, a Linux
# leg back on a hosted runner's userland or a dropped floor lets the floor
# drift with no other check noticing until a user's loader refuses the binary.
def without_comments(text: str) -> str:
    return "\n".join(line for line in text.splitlines()
                     if not line.lstrip().startswith("#"))

def job_body(text: str, job: str) -> str:
    match = re.search(rf"(?ms)^  {re.escape(job)}:\s*\n(.*?)(?=^  [A-Za-z0-9_-]+:\s*$|\Z)", text)
    return match.group(1) if match else ""

FLOOR_IMAGE = r"ubuntu:22\.04@sha256:[0-9a-f]{64}"
FLOORS = {"CBM_GLIBC_FLOOR": "2.35", "CBM_GLIBCXX_FLOOR": "3.4.30"}
if (workflows / "_build.yml").exists() and (workflows / "pr.yml").exists():
    build_text = without_comments((workflows / "_build.yml").read_text())
    pr_text = without_comments((workflows / "pr.yml").read_text())
    build_linux = job_body(build_text, "build-linux")
    floor_images = set()
    for leg, body in (("_build.yml build-linux", build_linux),
                      ("pr.yml glibc-floor", job_body(pr_text, "glibc-floor"))):
        image = re.search(rf"(?m)^    container:\s*\n      image:\s*({FLOOR_IMAGE})\s*$", body)
        if not image:
            failures.append(f"{leg}: must run in a container pinned by digest to "
                            f"ubuntu:22.04 (`image: ubuntu:22.04@sha256:<64 hex>`)")
        else:
            floor_images.add(image.group(1))
        for var, value in FLOORS.items():
            if not re.search(rf'(?m)^\s+{var}:\s*"{re.escape(value)}"\s*$', body):
                failures.append(f"{leg}: must declare {var}: \"{value}\" for the "
                                f"composition gate (the pinned image's floor)")
        if "check-binary-composition.sh" not in body and \
                "prepare-release-candidates.sh" not in body:
            failures.append(f"{leg}: must run the composition gate on the "
                            f"container-built binary")
    # The release smoke RUNS the standard Linux binary on that floor (user
    # decision R105, #2887): every core smoke-unix Linux leg, amd64 AND arm64,
    # starts and indexes its own artifact in a plain container of the SAME
    # digest, in a step that gates like its siblings.
    smoke_path = workflows / "_smoke.yml"
    smoke_text = without_comments(smoke_path.read_text()) if smoke_path.exists() else ""
    smoke_unix = job_body(smoke_text, "smoke-unix")
    runtime = [step for step in re.split(r"(?m)^(?=      - )", smoke_unix)
               if "scripts/ci/check-glibc-floor-runtime.sh" in step]
    leg = "_smoke.yml smoke-unix runtime start check"
    if len(runtime) != 1:
        failures.append(f"{leg}: smoke-unix must run scripts/ci/check-glibc-floor-runtime.sh "
                        f"in exactly one step, found {len(runtime)}")
    else:
        step = runtime[0]
        if not re.search(r"(?m)^        if:\s*matrix\.goos == 'linux'\s*$", step):
            failures.append(f"{leg}: must run on every Linux leg, amd64 and arm64 alike "
                            "(`if: matrix.goos == 'linux'`)")
        if "continue-on-error" in step or \
                re.search(r"(?m)^    continue-on-error:", smoke_unix):
            failures.append(f"{leg}: must gate the release smoke (no continue-on-error)")
        images = set(re.findall(rf"({FLOOR_IMAGE})(?![0-9a-f])", step))
        if len(images) != 1 or "--image" not in step:
            failures.append(f"{leg}: must pass --image with the floor image pinned by "
                            f"digest (ubuntu:22.04@sha256:<64 hex>), found {sorted(images)}")
        else:
            floor_images |= images
    core_unix = re.search(r"(?ms)CORE_UNIX='\[(.*?)\]'", smoke_text)
    linux_arches = sorted(re.findall(r'"goos":"linux","goarch":"(\w+)"',
                                     core_unix.group(1) if core_unix else ""))
    if linux_arches != ["amd64", "arm64"]:
        failures.append("_smoke.yml setup-matrix: the core smoke-unix legs must cover linux "
                        f"amd64 and arm64 (each runs the floor runtime check), found {linux_arches}")
    if len(floor_images) > 1:
        failures.append("_build.yml build-linux, pr.yml glibc-floor and the _smoke.yml runtime "
                        "start check must pin the SAME ubuntu:22.04 digest: "
                        + ", ".join(sorted(floor_images)))
    arches = sorted(re.findall(r"(?m)^          - arch:\s*(\S+)\s*$", build_linux))
    if arches != ["amd64", "arm64"]:
        failures.append("_build.yml build-linux: must build exactly the amd64 and arm64 "
                        f"standard Linux binaries, found {arches}")
    if re.search(r"(?m)^\s+goos:\s*linux\s*$", job_body(build_text, "build-unix")):
        failures.append("_build.yml build-unix: a standard Linux leg is back on a hosted "
                        "runner's userland; it belongs in build-linux's pinned container")

# Defender posture: hosted Windows runners have real-time protection
# POLICY-LOCKED OFF (verified 2026-07-27: WinDefend starts, Set-MpPreference
# accepts, RTP stays off), so runner jobs must NOT gate on enabling it; the
# LOCAL VM leg enforces Defender-ON via the same canonical script in its
# preflight (see LOCAL_REQUIRED below) — superset coverage where the platform
# allows it.
for name in ("_test.yml", "_soak.yml", "_smoke.yml", "pr.yml"):
    path = workflows / name
    if path.exists() and "ensure-defender.ps1" in path.read_text():
        failures.append(
            f"{name}: ensure-defender.ps1 must not gate hosted runners — RTP is "
            f"policy-locked off there; the VM preflight owns Defender-ON coverage")

# ── Layer 4: the local venues route through the same entries ──
compose = root / "test-infrastructure" / "docker-compose.yml"
if compose.exists():
    text = compose.read_text()
    for number, line in enumerate(text.splitlines(), 1):
        s = line.strip()
        if s.startswith("#"):
            continue
        if re.search(r"scripts/(smoke-test|soak-test)\.sh", s):
            failures.append(
                f"docker-compose.yml:{number}: internal harness called directly — "
                f"route through smoke-local.sh / soak-legs.sh\n      {s}")

for local in ["test-infrastructure/vm/win.sh",
              "test-infrastructure/vm/vm-run-tests.sh"]:
    path = root / local
    if not path.exists():
        continue
    text = path.read_text()
    for number, line in enumerate(text.splitlines(), 1):
        s = line.strip()
        if s.startswith("#"):
            continue
        if re.search(r"scripts/(smoke-test|soak-test)\.sh", s):
            failures.append(
                f"{local}:{number}: internal harness called directly — route "
                f"through the canonical entries\n      {s}")

# The parity lanes exist on the LOCAL venues too: artifact-flow smoke and the
# glibc-floor leg in compose/run.sh, Defender preflight in the VM driver.
LOCAL_REQUIRED = [
    ("test-infrastructure/docker-compose.yml", r"scripts/ci/smoke-artifact\.sh",
     "the local artifact-flow smoke lane exists"),
    ("test-infrastructure/docker-compose.yml", r"Dockerfile\.glibc22",
     "the glibc-floor venue exists"),
    ("test-infrastructure/run.sh", r"smoke-artifact",
     "run.sh exposes the artifact-flow smoke leg"),
    ("test-infrastructure/run.sh", r"glibc-floor",
     "run.sh exposes the glibc-floor leg"),
    # Slash-agnostic: the VM driver invokes it via a Windows path
    # (C:\cbm\scripts\ci\ensure-defender.ps1).
    ("test-infrastructure/vm/win.sh", r"ensure-defender\.ps1",
     "the VM preflight enforces Defender-ON parity"),
    ("test-infrastructure/vm/win.sh", r"scripts/ci/smoke-artifact\.sh",
     "the VM driver exposes the artifact-flow smoke lane"),
]
for local, pattern, why in LOCAL_REQUIRED:
    path = root / local
    if path.exists() and not re.search(pattern, path.read_text()):
        failures.append(f"{local}: missing required `{pattern}` — {why}")

# Native Windows process lookup searches system locations before PATH. A bare
# `bash` argv launched by embedded Python can therefore select the WSL alias
# instead of the MSYS2 Bash that is already running this contract. Every
# shell-hosted Python block must receive the current `$BASH` as an explicit
# argument and launch that resolved path. Enforce this textually on every
# maintained shell surface so the rule is deterministic on non-Windows hosts
# too, rather than relying on a runner to happen to have the WSL alias.
BARE_BASH_ARGV = re.compile(r"""[\[(]\s*["']bash["']\s*,""")
shell_surfaces = list(root.glob("*.sh"))
for directory in ("tests", "scripts", "test-infrastructure", "pkg"):
    base = root / directory
    if not base.exists():
        continue
    shell_surfaces.extend(base.rglob("*.sh"))
for path in sorted(shell_surfaces):
    text = path.read_text(encoding="utf-8")
    for match in BARE_BASH_ARGV.finditer(text):
        number = text.count("\n", 0, match.start()) + 1
        relative = path.relative_to(root).as_posix()
        failures.append(
            f"{relative}:{number}: embedded Python must launch the current "
            "$BASH by explicit argv path; bare `bash` is WSL-alias-sensitive "
            "under native Windows process lookup"
        )

# ── Release archives are extracted from an ISOLATED directory ──
# The release/dry-run verify jobs used to download archives into the tracked
# checkout, so the extractor scanned a directory that also held repo files.
# Both now stage into $RUNNER_TEMP. This assertion lived in the archive-extractor
# contract, which was deleted with the UI-pack architecture it tested; the fix
# itself is unrelated to packs, so its guard moves here rather than vanishing.
for name in ("release.yml", "dry-run.yml"):
    text = (workflows / name).read_text(encoding="utf-8")
    if "scripts/ci/extract-release-archives.sh" not in text:
        continue
    if "$RUNNER_TEMP/release-archives" not in text:
        failures.append(
            f"{name}: release archives must be downloaded into "
            "$RUNNER_TEMP/release-archives, never into the tracked checkout"
        )

if failures:
    print("VENUE PARITY CONTRACT VIOLATED — one harness, every venue:")
    for failure in failures:
        print(f"  {failure}")
    sys.exit(1)

print(f"venue-parity contract OK ({seen} workflows marker-checked, "
      f"{len(VENUE_WORKFLOWS)} venue workflows whitelist-walked, "
      f"{len(EXEMPT_STEPS)} deliberate step exemptions)")
PYEOF

# ── Layer 5: interface probes (real repo root only — the fake-root RED-proof
# trees carry no scripts). Every entry answers --help; the strict ones reject
# an unknown flag with exit 2 and the uniform "Please consult --help." line.
if [ -d "$ROOT/scripts" ] && [ -f "$ROOT/scripts/test.sh" ]; then
    probe_failures=0

    HELP_ENTRIES="
scripts/test.sh
scripts/build.sh
scripts/ci/codeql-retrace-vendored.sh
scripts/lint.sh
scripts/smoke-local.sh
scripts/soak-legs.sh
scripts/smoke-test.sh
scripts/soak-test.sh
scripts/smoke-invariants.sh
scripts/ci/preflight-docker.sh
scripts/ci/require-all-green.sh
scripts/ci/verify-shard-union.sh
scripts/ci/select-lanes.sh
scripts/ci/test-impact-shadow.sh
scripts/ci/generate-sbom.py
scripts/package-release.sh
scripts/ci/smoke-artifact.sh
scripts/ci/check-glibc-floor-runtime.sh
scripts/fuzz.sh
scripts/memwaste.sh
test-infrastructure/run.sh
test-infrastructure/vm/vm-smoke.sh
test-infrastructure/vm/vm-run-tests.sh
test-infrastructure/vm/win.sh
"
    for entry in $HELP_ENTRIES; do
        case "$entry" in
        *.py) out=$(cd "$ROOT" && python3 "$entry" --help 2>&1) && rc=0 || rc=$? ;;
        *) out=$(cd "$ROOT" && bash "$entry" --help 2>&1) && rc=0 || rc=$? ;;
        esac
        # Substring test in-shell: piping into `grep -q` is unsafe under
        # `set -o pipefail` because grep exits at the first match and the
        # writer takes EPIPE on any payload larger than the pipe buffer,
        # turning a SATISFIED contract into a probe failure (macOS, 698-byte
        # --help vs a 512-byte PIPE_BUF).
        case "$out" in
        *"Usage:"*) has_usage=1 ;;
        *) has_usage=0 ;;
        esac
        if [ "$rc" -ne 0 ] || [ "$has_usage" -eq 0 ]; then
            echo "INTERFACE CONTRACT: $entry --help must exit 0 and print a Usage: block (rc=$rc)" >&2
            probe_failures=1
        fi
    done

    # Strict-flag probe: hermetic entries only (no external deps before their
    # argument validation). vm-run-tests takes free-form suite names and
    # win.sh/run.sh need infra before dispatch — their --help is probed above.
    STRICT_ENTRIES="
scripts/test.sh
scripts/build.sh
scripts/ci/codeql-retrace-vendored.sh
scripts/lint.sh
scripts/smoke-local.sh
scripts/soak-legs.sh
scripts/ci/preflight-docker.sh
test-infrastructure/vm/vm-smoke.sh
scripts/smoke-invariants.sh
scripts/fuzz.sh
scripts/memwaste.sh
scripts/ci/select-lanes.sh
scripts/ci/test-impact-shadow.sh
scripts/ci/check-glibc-floor-runtime.sh
"
    for entry in $STRICT_ENTRIES; do
        out=$(cd "$ROOT" && bash "$entry" --definitely-not-a-flag 2>&1) && rc=0 || rc=$?
        case "$out" in
        *"Please consult --help."*) has_hint=1 ;;
        *) has_hint=0 ;;
        esac
        if [ "$rc" -ne 2 ] || [ "$has_hint" -eq 0 ]; then
            echo "INTERFACE CONTRACT: $entry must reject unknown flags with exit 2 + 'Please consult --help.' (rc=$rc)" >&2
            probe_failures=1
        fi
    done

    if [ "$probe_failures" -ne 0 ]; then
        echo "VENUE PARITY CONTRACT VIOLATED — interface probes failed (layer 5)" >&2
        exit 1
    fi
    echo "interface probes OK ($(printf '%s' "$HELP_ENTRIES" | grep -c .) --help entries, $(printf '%s' "$STRICT_ENTRIES" | grep -c .) strict-flag entries)"
fi

# ── Layer 6: sanitizer runtime defaults (real repo root only). Drives the REAL
# scripts/test.sh in --suites mode with a no-op `make` first on PATH and a
# probe standing in for the test-runner: the probe answers the build-config
# handshake, then records the ASAN_OPTIONS it inherited. Every case sets or
# unsets ASAN_OPTIONS itself, because this contract runs INSIDE test.sh, whose
# own export would otherwise leak in.
if [ -d "$ROOT/scripts" ] && [ -f "$ROOT/scripts/test.sh" ]; then
    asan_failures=0
    asan_tmp="$(mktemp -d)"
    trap 'rm -rf "$asan_tmp"' EXIT
    mkdir -p "$asan_tmp/bin" "$asan_tmp/build"
    printf '#!/usr/bin/env bash\nexit 0\n' > "$asan_tmp/bin/make"
    cat > "$asan_tmp/build/test-runner" <<'EOF'
#!/usr/bin/env bash
if [ "${1:-}" = "--build-config" ]; then
    printf 'sanitized=1 test_seams=1\n'
    exit 0
fi
printf '%s' "${ASAN_OPTIONS-<unset>}" > "$CBM_ASAN_PROBE_OUT"
EOF
    chmod +x "$asan_tmp/bin/make" "$asan_tmp/build/test-runner"

    # asan_case LABEL GIVEN WANT: GIVEN is the caller's ASAN_OPTIONS ("<unset>"
    # for none), WANT the exact value the runner must receive.
    asan_case() {
        local label="$1" given="$2" want="$3" seen rc
        rm -f "$asan_tmp/seen"
        (
            if [ "$given" = "<unset>" ]; then
                unset ASAN_OPTIONS
            else
                export ASAN_OPTIONS="$given"
            fi
            cd "$ROOT" && PATH="$asan_tmp/bin:$PATH" CBM_NO_CCACHE=1 \
                CBM_ASAN_PROBE_OUT="$asan_tmp/seen" \
                bash scripts/test.sh --suites probe "BUILD_DIR=$asan_tmp/build"
        ) >"$asan_tmp/log" 2>&1 && rc=0 || rc=$?
        seen="$(cat "$asan_tmp/seen" 2>/dev/null || printf '<runner not reached>')"
        if [ "$rc" -ne 0 ] || [ "$seen" != "$want" ]; then
            echo "SANITIZER DEFAULTS: $label: runner got ASAN_OPTIONS=[$seen], want [$want] (test.sh rc=$rc)" >&2
            sed 's/^/      /' "$asan_tmp/log" >&2
            asan_failures=1
        fi
    }

    asan_case "unset" "<unset>" \
        "detect_stack_use_after_return=0"
    asan_case "other options kept" "detect_leaks=1:halt_on_error=1" \
        "detect_leaks=1:halt_on_error=1:detect_stack_use_after_return=0"
    asan_case "explicit setting wins (test-diag)" \
        "detect_stack_use_after_return=1:strict_string_checks=1:detect_stack_use_after_scope=1" \
        "detect_stack_use_after_return=1:strict_string_checks=1:detect_stack_use_after_scope=1"

    if [ "$asan_failures" -ne 0 ]; then
        echo "VENUE PARITY CONTRACT VIOLATED — sanitizer runtime defaults failed (layer 6)" >&2
        exit 1
    fi
    echo "sanitizer runtime defaults OK (3 ASAN_OPTIONS cases through scripts/test.sh)"
fi

# ── Layer 7: file modes (real repo root only, #1483). The activation tests
# install the test-runner or the image probe beside it and refuse a group- or
# world-writable file, so test.sh must not pass the caller's umask on, and must
# repair both files and their folder when an earlier build under umask 002 left
# them group-writable. Same no-op `make` and probe runner as layer 6. Windows has no
# such mode bits.
case "$(uname -s)" in
    MINGW* | MSYS* | CYGWIN*) mode_bits=0 ;;
    *) mode_bits=1 ;;
esac
if [ "$mode_bits" -eq 1 ] && [ -d "$ROOT/scripts" ] && [ -f "$ROOT/scripts/test.sh" ]; then
    mode_tmp="$(mktemp -d)"
    trap 'rm -rf "${asan_tmp:-}" "$mode_tmp"' EXIT
    mkdir -p "$mode_tmp/bin" "$mode_tmp/build"
    printf '#!/usr/bin/env bash\nexit 0\n' > "$mode_tmp/bin/make"
    cat > "$mode_tmp/build/test-runner" <<'EOF'
#!/usr/bin/env bash
if [ "${1:-}" = "--build-config" ]; then
    printf 'sanitized=1 test_seams=1\n'
    exit 0
fi
printf '%s %s %s %s' "$(umask)" "$(ls -l "$0" | cut -c1-10)" \
    "$(ls -l "$0-image-probe" | cut -c1-10)" "$(ls -ld "$(dirname "$0")" | cut -c1-10)" > "$CBM_MODE_PROBE_OUT"
EOF
    chmod 755 "$mode_tmp/bin/make"
    : > "$mode_tmp/build/test-runner-image-probe"
    chmod 775 "$mode_tmp/build/test-runner" "$mode_tmp/build/test-runner-image-probe"
    chmod 775 "$mode_tmp/build"
    (
        umask 002
        cd "$ROOT" && PATH="$mode_tmp/bin:$PATH" CBM_NO_CCACHE=1 \
            CBM_MODE_PROBE_OUT="$mode_tmp/seen" \
            bash scripts/test.sh --suites probe "BUILD_DIR=$mode_tmp/build"
    ) >"$mode_tmp/log" 2>&1 && rc=0 || rc=$?
    seen="$(cat "$mode_tmp/seen" 2>/dev/null || printf '<runner not reached>')"
    want="0022 -rwxr-xr-x -rwxr-xr-x drwxr-xr-x"
    if [ "$rc" -ne 0 ] || [ "$seen" != "$want" ]; then
        echo "FILE MODES: under umask 002 the runner saw [$seen], want [$want] (test.sh rc=$rc)" >&2
        sed 's/^/      /' "$mode_tmp/log" >&2
        echo "VENUE PARITY CONTRACT VIOLATED — file modes failed (layer 7)" >&2
        exit 1
    fi
    echo "file modes OK (umask 002 caller, group-writable runner, image probe and build folder)"
fi
