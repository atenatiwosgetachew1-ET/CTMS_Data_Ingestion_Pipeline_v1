import hashlib
from pathlib import Path
import tempfile
import unittest

from ctms_producer.pipeline.planner import checked_rows, verified_bytes


class StagingTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name) / "stage"
        self.root.mkdir()
        self.data = b'{"id":1}\n{"id":2}\n'
        self.digest = hashlib.sha256(self.data).hexdigest()
        (self.root / "rows").write_bytes(self.data)

    def test_exact_bytes_and_row_count(self):
        self.assertEqual(checked_rows(self.root, "rows", self.digest, 2), self.data.splitlines())
        for invalid in (1, True, "2"):
            with self.assertRaisesRegex(ValueError, "row count"):
                checked_rows(self.root, "rows", self.digest, invalid)
        with self.assertRaisesRegex(ValueError, "checksum"):
            checked_rows(self.root, "rows", "0" * 64, 2)

    def test_invalid_paths(self):
        outside = self.root.parent / "outside"
        outside.write_bytes(self.data)
        (self.root / "link").symlink_to(outside)
        for uri in (str(outside), "../outside", "link"):
            with self.assertRaisesRegex(ValueError, "staging path"):
                verified_bytes(self.root, uri, self.digest)
