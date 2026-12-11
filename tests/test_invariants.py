"""Tests for static invariant lints, JSON boolean parsing, and security/config boundaries."""

from __future__ import annotations

from pathlib import Path
import sys
import tempfile
import unittest

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from herdr_fleet.config import load_config
from herdr_fleet.web_server import (
    _parse_bool_field,
    read_task_artifact,
    resolve_artifact_local_path,
)
from tools.check_repo import run_lints


class RepoInvariantTests(unittest.TestCase):
    def test_static_repo_lints_pass(self) -> None:
        self.assertEqual(run_lints(ROOT, check_docs=True), [])

    def test_parse_bool_field_handles_null_strings_and_invalid_values(self) -> None:
        self.assertTrue(_parse_bool_field({}, "flag", True))
        self.assertFalse(_parse_bool_field({}, "flag", False))
        self.assertTrue(_parse_bool_field({"flag": None}, "flag", True))
        self.assertFalse(_parse_bool_field({"flag": None}, "flag", False))
        self.assertTrue(_parse_bool_field({"flag": True}, "flag", False))
        self.assertFalse(_parse_bool_field({"flag": False}, "flag", True))
        self.assertFalse(_parse_bool_field({"flag": "false"}, "flag", True))
        self.assertFalse(_parse_bool_field({"flag": "0"}, "flag", True))
        self.assertTrue(_parse_bool_field({"flag": "true"}, "flag", False))
        self.assertTrue(_parse_bool_field({"flag": "1"}, "flag", False))
        with self.assertRaises(ValueError):
            _parse_bool_field({"flag": "maybe"}, "flag", True)
        with self.assertRaises(ValueError):
            _parse_bool_field({"flag": 2}, "flag", True)

    def test_artifact_reader_blocks_outside_and_traversal_paths(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(tmp)
            cfg = load_config(config_path=base / "config.toml", state_dir=base / "state")
            outside = base / "secret.txt"
            outside.write_text("top-secret", encoding="utf-8")

            with self.assertRaises(ValueError):
                read_task_artifact(cfg, path=str(outside))
            with self.assertRaises(ValueError):
                read_task_artifact(cfg, path="../secret.txt", task_id="T001")
            with self.assertRaises(ValueError):
                resolve_artifact_local_path(cfg, path=str(outside))
            with self.assertRaises(ValueError):
                resolve_artifact_local_path(cfg, path="../../etc/passwd", task_id="T001")


if __name__ == "__main__":
    unittest.main()
