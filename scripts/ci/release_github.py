"""GitHub and registry access for the release automation scripts.

Shared by scripts/ci/rc-reconcile.py and scripts/ci/release-retry.py. Every
call either returns a definite answer or raises ReleaseApiError: there is no
"empty on failure". An API error that read as "absent" would delete a draft a
registry still serves, or open a second tracking issue.

GitHub goes through the `gh` CLI (authenticated by GH_TOKEN in the workflow).
Tags are read and written through the REST API (matching-refs, git/refs), so
nothing here needs a git checkout with push credentials or the tagged commit
locally. npm and PyPI are read anonymously over HTTPS.

Tests substitute these classes with in-memory fakes of the same methods.
"""

import json
import subprocess
import urllib.error
import urllib.request

PACKAGE = "codebase-memory-mcp"


class ReleaseApiError(Exception):
    pass


class GitHub:
    def __init__(self, repo, runner=subprocess.run):
        self.repo = repo
        self._runner = runner

    def _gh(self, *args):
        proc = self._runner(["gh", *args], capture_output=True, text=True)
        if proc.returncode != 0:
            raise ReleaseApiError(f"gh {' '.join(args[:3])}: {proc.stderr.strip()[:300]}")
        return proc.stdout

    def _json_lines(self, path):
        """Every element of a (paginated) JSON list endpoint."""
        out = self._gh("api", path, "--paginate", "--jq", ".[]")
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    # ── releases and tags ─────────────────────────────────────────
    def releases(self):
        rows = self._json_lines(f"repos/{self.repo}/releases?per_page=100")
        return [{"tag": r["tag_name"], "draft": bool(r["draft"])} for r in rows]

    def tag_refs(self, prefix):
        """{tag name: object sha} for tags starting with prefix (e.g. "v", "pkg/go/v")."""
        rows = self._json_lines(f"repos/{self.repo}/git/matching-refs/tags/{prefix}")
        return {r["ref"][len("refs/tags/"):]: r["object"]["sha"] for r in rows}

    def tag_commit(self, tag):
        refs = self._json_lines(f"repos/{self.repo}/git/matching-refs/tags/{tag}")
        exact = [r for r in refs if r["ref"] == f"refs/tags/{tag}"]
        if len(exact) != 1:
            raise ReleaseApiError(f"tag {tag} not found")
        obj = exact[0]["object"]
        if obj["type"] == "tag":  # annotated: peel to the commit
            obj = json.loads(self._gh("api", f"repos/{self.repo}/git/tags/{obj['sha']}"))["object"]
        if obj["type"] != "commit":
            raise ReleaseApiError(f"tag {tag} does not point at a commit")
        return obj["sha"]

    def create_tag(self, tag, sha):
        self._gh("api", "-X", "POST", f"repos/{self.repo}/git/refs",
                 "-f", f"ref=refs/tags/{tag}", "-f", f"sha={sha}")

    def delete_tag(self, tag):
        self._gh("api", "-X", "DELETE", f"repos/{self.repo}/git/refs/tags/{tag}")

    def undraft(self, tag):
        self._gh("release", "edit", tag, "--draft=false", "--repo", self.repo)

    def delete_draft(self, tag):
        self._gh("release", "delete", tag, "--yes", "--cleanup-tag", "--repo", self.repo)

    # ── workflow runs ─────────────────────────────────────────────
    def release_runs(self, query=""):
        out = self._gh("api", f"repos/{self.repo}/actions/workflows/release.yml/runs?per_page=100{query}",
                       "--jq", ".workflow_runs[]")
        return [json.loads(line) for line in out.splitlines() if line.strip()]

    def run(self, run_id):
        return json.loads(self._gh("api", f"repos/{self.repo}/actions/runs/{run_id}"))

    def attempt_jobs(self, run_id, attempt):
        # Ten per page: a release run has ~80 jobs with steps, and larger pages
        # of this endpoint have answered HTTP 502.
        jobs = []
        for page in range(1, 31):
            out = self._gh("api", f"repos/{self.repo}/actions/runs/{run_id}/attempts/{attempt}/jobs?per_page=10&page={page}",
                           "--jq", ".jobs[] | {name, conclusion, steps: [(.steps // [])[] | {name, conclusion}]}")
            batch = [json.loads(line) for line in out.splitlines() if line.strip()]
            jobs.extend(batch)
            if len(batch) < 10:
                return jobs
        raise ReleaseApiError(f"run {run_id} attempt {attempt}: more than 300 jobs")

    def rerun_failed(self, run_id):
        self._gh("run", "rerun", str(run_id), "--failed", "--repo", self.repo)

    # ── the tracking issue ────────────────────────────────────────
    def bot_issues(self):
        return self._json_lines(f"repos/{self.repo}/issues?state=open&creator=github-actions%5Bbot%5D&per_page=100")

    def create_issue(self, title, body):
        return json.loads(self._gh("api", "-X", "POST", f"repos/{self.repo}/issues",
                                   "-f", f"title={title}", "-f", f"body={body}"))["number"]

    def issue_comments(self, number):
        return self._json_lines(f"repos/{self.repo}/issues/{number}/comments?per_page=100")

    def comment(self, number, body):
        self._gh("api", "-X", "POST", f"repos/{self.repo}/issues/{number}/comments", "-f", f"body={body}")


class Registries:
    """npm and PyPI, read anonymously. A 404 is an answer; anything else raises."""

    def __init__(self, opener=urllib.request.urlopen):
        self._open = opener

    def _get_json(self, url):
        try:
            with self._open(url, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise ReleaseApiError(f"{url}: HTTP {exc.code}") from exc
        except (urllib.error.URLError, OSError, ValueError) as exc:
            raise ReleaseApiError(f"{url}: {exc}") from exc

    def npm_versions(self):
        doc = self._get_json(f"https://registry.npmjs.org/{PACKAGE}")
        if not doc or not isinstance(doc.get("versions"), dict):
            raise ReleaseApiError("npm: no version list")
        return sorted(doc["versions"])

    def pypi_versions(self):
        doc = self._get_json(f"https://pypi.org/pypi/{PACKAGE}/json")
        if not doc or not isinstance(doc.get("releases"), dict):
            raise ReleaseApiError("PyPI: no release list")
        return sorted(doc["releases"])

    def npm_has(self, version):
        return self._get_json(f"https://registry.npmjs.org/{PACKAGE}/{version}") is not None

    def pypi_has(self, pep440_version):
        return self._get_json(f"https://pypi.org/pypi/{PACKAGE}/{pep440_version}/json") is not None
