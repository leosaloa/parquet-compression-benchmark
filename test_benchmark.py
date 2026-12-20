import json
import subprocess
import sys
import unittest
from statistics import median

from benchmark import events


class BenchmarkTest(unittest.TestCase):
    def test_reproducible_events(self):
        self.assertTrue(events(101).equals(events(101)))

    def test_cli(self):
        raw = subprocess.check_output([sys.executable, "benchmark.py", "--rows", "101",
                                       "--rounds", "2", "--group-size", "40"])
        report = json.loads(raw)
        samples = report["samples"]
        self.assertEqual([s["footer_codec"] for s in samples],
                         ["SNAPPY", "ZSTD", "ZSTD", "SNAPPY"])
        self.assertEqual([s["round"] for s in samples], [1, 1, 2, 2])
        for sample in samples:
            self.assertEqual(sample["groups"], 3)
            self.assertEqual(sample["codec"].upper(), sample["footer_codec"])
        for codec in ("snappy", "zstd"):
            for key in ("bytes", "write_ms", "read_ms"):
                values = [s[key] for s in samples if s["codec"] == codec]
                self.assertGreater(min(values), 0)
                self.assertEqual(report["median"][codec][key], median(values))
