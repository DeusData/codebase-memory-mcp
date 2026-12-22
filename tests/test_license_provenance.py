"""Regression for a fork whose upstream license changed after vendoring."""

import contextlib
import importlib.util
import io
from pathlib import Path
import unittest
from unittest.mock import patch


path = Path(__file__).resolve().parents[1] / "scripts" / "audit-license-provenance.py"
spec = importlib.util.spec_from_file_location("audit", path)
audit = importlib.util.module_from_spec(spec)
spec.loader.exec_module(audit)
PIN = "bed97e448a70be12842e8c55672cbaf8dd5e5a39"


class ForkProvenance(unittest.TestCase):
    def check(self, altered):
        license_text = (Path(audit.GRAMMARS) / "dotenv" / "LICENSE").read_text(encoding="utf-8")
        manifest = (Path(audit.GRAMMARS) / "MANIFEST.md").read_text(encoding="utf-8")

        def upstream(repo, filename, ref=None):
            if (repo, filename, ref) == ("pnx/tree-sitter-dotenv", "LICENSE", PIN):
                return license_text + ("!" if altered else "")
            return None

        def listing(directory):
            return ["dotenv"] if Path(directory) == Path(audit.GRAMMARS) else ["LICENSE"]

        def open_file(name, *args, **kwargs):
            if str(name) == "/tmp/audit_licenses_results.json":
                return io.StringIO()
            return Path(name).open(*args, **kwargs)

        with patch.object(audit, "LIBS", {}), patch.object(audit.os, "listdir", listing), \
                patch.object(audit, "open", open_file, create=True), \
                patch.object(audit, "upstream_default_license", return_value="new upstream notice"), \
                patch.object(audit, "upstream_file", side_effect=upstream), \
                contextlib.redirect_stdout(io.StringIO()) as output:
            audit.main()
        self.assertIn("IDENTICAL@PINNED: 1", output.getvalue())
        self.assertIn(PIN, next(line for line in manifest.splitlines() if line.startswith("| dotenv |")))

    def test_exact_pinned_license(self):
        self.check(False)

    def test_edited_license_still_fails(self):
        with self.assertRaises(SystemExit) as failure:
            self.check(True)
        self.assertEqual(failure.exception.code, 1)


if __name__ == "__main__":
    unittest.main()
