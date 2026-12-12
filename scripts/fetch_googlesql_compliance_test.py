"""Unit tests for scripts/fetch_googlesql_compliance.py."""

from __future__ import annotations

import io
import json
import unittest
from unittest import mock

if __package__:
    from . import fetch_googlesql_compliance as mod
else:
    import fetch_googlesql_compliance as mod


class _FakeResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()
        return False


class FetchGooglesqlComplianceTest(unittest.TestCase):
    def test_git_blob_sha1_matches_git_hash_object(self):
        # `printf 'hello\n' | git hash-object --stdin` == ce013625030ba8dba906f756967f9e9ca394464a
        self.assertEqual(
            mod.git_blob_sha1(b"hello\n"),
            "ce013625030ba8dba906f756967f9e9ca394464a",
        )

    def test_verify_blob_sha_accepts_match_and_rejects_mismatch(self):
        payload = b"SELECT 1;\n"
        sha = mod.git_blob_sha1(payload)
        mod.verify_blob_sha("a.test", payload, sha)
        with self.assertRaises(ValueError):
            mod.verify_blob_sha("a.test", b"SELECT 2;\n", sha)
        with self.assertRaises(ValueError):
            mod.verify_blob_sha("a.test", payload, "not-a-sha")

    def test_resolve_commit_sha_fetches_immutable_sha(self):
        commit_sha = "a" * 40
        body = json.dumps({"sha": commit_sha}).encode("utf-8")
        with mock.patch.object(
            mod.urllib.request, "urlopen", return_value=_FakeResponse(body)
        ) as mocked:
            self.assertEqual(mod.resolve_commit_sha("2026.7.2"), commit_sha)
            req = mocked.call_args[0][0]
            self.assertTrue(req.full_url.endswith("/commits/2026.7.2"))

        # Already a 40-char hex SHA does not hit the network.
        with mock.patch.object(mod.urllib.request, "urlopen") as mocked:
            self.assertEqual(mod.resolve_commit_sha(commit_sha), commit_sha)
            mocked.assert_not_called()


if __name__ == "__main__":
    unittest.main()
