#!/usr/bin/env python3
"""Unit tests for scripts/fuzz_collector.py."""

import json
import pathlib
import sys
import tempfile
import unittest

SCRIPTS_DIR = pathlib.Path(__file__).resolve().parent
if str(SCRIPTS_DIR) not in sys.path:
  sys.path.insert(0, str(SCRIPTS_DIR))

import fuzz_collector  # noqa: E402


class MergeIntoAtomicityTest(unittest.TestCase):

  def setUp(self) -> None:
    self._tmp = tempfile.TemporaryDirectory()
    self.root = pathlib.Path(self._tmp.name)
    self.incoming = self.root / "incoming"
    self.store = self.root / "store"
    self.incoming.mkdir()

  def tearDown(self) -> None:
    self._tmp.cleanup()

  def _sample_record(self, rec_id: str = "rec-1") -> dict:
    return {
        "id": rec_id,
        "bug_id": "bug-1",
        "fuzzer": "sql_oracle",
        "category": "mismatch",
        "seed": "42",
        "discovered_at": "2026-12-07T00:00:00Z",
        "sql_file": "sql/a.sql",
        "test_file": "tests/a.test",
        "failing_queries": ["SELECT 1;"],
        "report_preview": "",
    }

  def test_corrupt_incoming_jsonl_copies_no_orphan_files(self) -> None:
    sql_file = self.incoming / "sql" / "a.sql"
    sql_file.parent.mkdir(parents=True)
    sql_file.write_text("SELECT 1;\n", encoding="utf-8")
    valid = json.dumps(self._sample_record())
    (self.incoming / "findings.jsonl").write_text(
        valid + "\n{truncated-json\n", encoding="utf-8"
    )

    with self.assertRaises(ValueError):
      fuzz_collector.merge_into(self.incoming, self.store)

    self.assertFalse((self.store / "sql" / "a.sql").exists())
    self.assertFalse((self.store / "findings.jsonl").exists())
    self.assertFalse((self.store / "SUMMARY.md").exists())

  def test_non_object_incoming_jsonl_copies_no_orphan_files(self) -> None:
    sql_file = self.incoming / "sql" / "a.sql"
    sql_file.parent.mkdir(parents=True)
    sql_file.write_text("SELECT 1;\n", encoding="utf-8")
    (self.incoming / "findings.jsonl").write_text("123\n", encoding="utf-8")

    with self.assertRaises(ValueError):
      fuzz_collector.merge_into(self.incoming, self.store)

    self.assertFalse((self.store / "sql" / "a.sql").exists())
    self.assertFalse((self.store / "findings.jsonl").exists())

  def test_symlink_in_incoming_copies_no_earlier_files(self) -> None:
    sql_file = self.incoming / "sql" / "a.sql"
    sql_file.parent.mkdir(parents=True)
    sql_file.write_text("SELECT 1;\n", encoding="utf-8")
    (self.incoming / "sql" / "z_link.sql").symlink_to(sql_file)
    (self.incoming / "findings.jsonl").write_text(
        json.dumps(self._sample_record()) + "\n",
        encoding="utf-8",
    )

    with self.assertRaises(SystemExit):
      fuzz_collector.merge_into(self.incoming, self.store)

    self.assertFalse((self.store / "sql" / "a.sql").exists())
    self.assertFalse((self.store / "findings.jsonl").exists())

  def test_valid_incoming_merges_files_and_index(self) -> None:
    sql_file = self.incoming / "sql" / "a.sql"
    sql_file.parent.mkdir(parents=True)
    sql_file.write_text("SELECT 1;\n", encoding="utf-8")
    (self.incoming / "findings.jsonl").write_text(
        json.dumps(self._sample_record()) + "\n",
        encoding="utf-8",
    )

    stats = fuzz_collector.merge_into(self.incoming, self.store)

    self.assertEqual(stats["files_added"], 1)
    self.assertEqual(stats["records_added"], 1)
    self.assertTrue((self.store / "sql" / "a.sql").exists())
    records = fuzz_collector.read_records(self.store)
    self.assertEqual(len(records), 1)
    self.assertEqual(records[0]["id"], "rec-1")
    self.assertTrue((self.store / "SUMMARY.md").exists())


if __name__ == "__main__":
  unittest.main()
