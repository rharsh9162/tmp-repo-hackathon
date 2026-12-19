"""Integration checks using the supplied files, without contacting AWS."""
from hashlib import sha256
from pathlib import Path
from unittest import TestCase, skipUnless
from unittest.mock import Mock

from lakehouse.bronze import BATCHES, delivery
from lakehouse.readiness import ready, WaitingForPreviousBatch
from lakehouse.storage import Storage, serialize

DATA = Path(__file__).resolve().parents[1] / "data"


@skipUnless(DATA.exists(), "Supply the three original source folders to run readiness checks")
class ReadinessTests(TestCase):
    def setUp(self):
        self.objects = {}
        self.digests = {}
        self.store = Storage.__new__(Storage)
        self.store.read = Mock(side_effect=self.read)
        for batch in BATCHES:
            manifest, files = delivery(DATA, batch)
            payload = serialize(manifest)
            self.digests[batch] = sha256(payload).hexdigest()
            for filename, data in {**files, "manifest.json":payload}.items():
                self.objects[f"bronze/{batch}/{filename}"] = data

    def read(self, key):
        if key not in self.objects:
            raise FileNotFoundError(key)
        return self.objects[key]

    def test_order_replay_and_changed_manifest(self):
        for batch in BATCHES:
            validated = ready(self.store, batch, self.digests[batch])
            self.assertFalse(validated["replay"])
            self.objects[f"control/{batch}/verified.json"] = serialize(dict(validated, verified=True))
            replay = ready(self.store, batch, self.digests[batch])
            self.assertTrue(replay["replay"])
            self.assertEqual(replay["attempt"], validated["attempt"])
            with self.assertRaises(ValueError):
                ready(self.store, batch, "changed")

    def test_missing_predecessor(self):
        with self.assertRaises(WaitingForPreviousBatch):
            ready(self.store, "day3", self.digests["day3"])

    def test_missing_and_modified_file(self):
        key = "bronze/day1/dealer_sales.csv"
        original = self.objects.pop(key)
        with self.assertRaises(FileNotFoundError):
            ready(self.store, "day1", self.digests["day1"])
        self.objects[key] = original + b"\n"
        with self.assertRaisesRegex(ValueError, "manifest mismatch"):
            ready(self.store, "day1", self.digests["day1"])
