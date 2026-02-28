"""Tests for sync service helper logic."""

import os
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from yadisk.exceptions import PathNotFoundError

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.argv[0] = os.path.join(REPO_ROOT, "src", "main.py")
sys.path.insert(0, os.path.join(REPO_ROOT, "src"))

from sync.service import _download_duplicate_docs, _is_isbn_group_marked_keep_many  # noqa: E402


class SyncServiceTests(unittest.TestCase):
    def test_isbn_group_marked_keep_many_when_subset(self) -> None:
        self.assertTrue(
            _is_isbn_group_marked_keep_many(
                "9781000000001",
                {"a", "b"},
                {"9781000000001": {"a", "b", "c"}},
            )
        )

    def test_isbn_group_not_marked_keep_many_when_missing_or_not_subset(self) -> None:
        self.assertFalse(
            _is_isbn_group_marked_keep_many(
                "9781000000001",
                {"a", "x"},
                {"9781000000001": {"a", "b", "c"}},
            )
        )
        self.assertFalse(
            _is_isbn_group_marked_keep_many(
                "9781000000001",
                {"a"},
                {},
            )
        )

    def test_download_duplicate_docs_skips_missing_public_resources(self) -> None:
        docs = {
            "missing": SimpleNamespace(
                md5="missing",
                ya_public_url="https://yadi.sk/i/missing",
                ya_path="/missing.doc",
            ),
            "ok": SimpleNamespace(
                md5="ok",
                ya_public_url="https://yadi.sk/i/ok",
                ya_path="/ok.pdf",
            ),
        }

        def _download(_client, doc, _config):
            if doc.md5 == "missing":
                raise PathNotFoundError(msg="resource missing")
            return f"/tmp/{doc.md5}.pdf"

        with patch("sync.service.download_file_locally", side_effect=_download):
            md5_to_local_path, unavailable_md5s = _download_duplicate_docs(
                {"missing", "ok"},
                docs,
                object(),
                {},
            )

        self.assertEqual(md5_to_local_path, {"ok": "/tmp/ok.pdf"})
        self.assertEqual(unavailable_md5s, {"missing"})
