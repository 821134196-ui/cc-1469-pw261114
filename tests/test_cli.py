"""Smoke tests for the CLI and artifact export."""

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from msgpush import cli, simulate


class CliTests(unittest.TestCase):
    def test_text_mode_runs(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            self.assertEqual(cli.main([]), 0)
        out = buf.getvalue()
        self.assertIn("LIFECYCLE", out)
        self.assertIn("SCHEDULER COMPARISON", out)

    def test_json_mode_shape(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            self.assertEqual(cli.main(["--json", "--only", "lifecycle"]), 0)
        data = json.loads(buf.getvalue())
        self.assertIn("steps", data)
        self.assertIn("run", data)

    def test_artifacts_written(self):
        with tempfile.TemporaryDirectory() as td:
            buf = io.StringIO()
            with redirect_stdout(buf):
                self.assertEqual(cli.main(["--out", td]), 0)
            for name in ("lifecycle.json", "comparison.json", "report.json"):
                path = Path(td) / name
                self.assertTrue(path.exists(), name)
                json.loads(path.read_text())


if __name__ == "__main__":
    unittest.main()
