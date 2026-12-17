"""Offline checks for the launcher. These do not start Docker or access real captures."""
import hashlib
import json
from pathlib import Path
import sqlite3
import sys
import tempfile
import unittest
from unittest.mock import patch

import run


class LocalTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        change = patch.object(run, "ROOT", self.root)
        change.start()
        self.addCleanup(change.stop)
        self.db = self.root / "input_activity.sqlite3"

    def test_no_new_database(self):
        with self.assertRaises(sqlite3.OperationalError):
            run.expected_hashes(0)
        self.assertFalse(self.db.exists())

    def test_marker_and_canonical_bytes(self):
        db = sqlite3.connect(self.db)
        with db:
            db.execute("CREATE TABLE activity_buckets(sequence INTEGER PRIMARY KEY, payload TEXT)")
            db.executemany("INSERT INTO activity_buckets VALUES (?,?)",
                           [(7, '{}'), (8, '{"b": 2, "a": 1}'), (9, '{"a":3}')])
        db.close()
        expected = [hashlib.sha256(b).hexdigest() for b in (b'{"a":1,"b":2}', b'{"a":3}')]
        self.assertEqual(run.expected_hashes(7), expected)
        with self.assertRaises(ValueError):
            run.expected_hashes(9)

    @patch.object(run, "docker")
    def test_spark_arguments(self, docker):
        run.submit("verify", {"hashes": ["sample"]})
        args, kwargs = docker.call_args
        self.assertIn(f"{run.HERE}:/app:ro", args)
        self.assertIn(run.NETWORK, args)
        self.assertIn(run.VOLUME, args)
        self.assertEqual(args[-2:], ("/app/bronze.py", "verify"))
        self.assertEqual(json.loads(kwargs["env"]["LAB_CHECKS"]), {"hashes": ["sample"]})

    @patch.object(run, "docker")
    def test_finish_does_not_start_a_second_writer(self, docker):
        with patch.object(sys, "argv", ["run.py", "finish"]):
            run.main()
        docker.assert_called_once_with("exec", run.NAME, "touch", "/tmp/finish-bronze")


if __name__ == "__main__":
    unittest.main(verbosity=2)
