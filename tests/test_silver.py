"""Test the Silver job with original CSVs and an in-memory S3 boundary."""
from contextlib import redirect_stdout
from hashlib import sha256
from io import StringIO
from pathlib import Path
from unittest import TestCase, skipUnless
from uuid import uuid4

from lakehouse.bronze import delivery, manifest
from lakehouse.parquet import SILVER
from lakehouse.silver_job import read_tables, run_silver
from lakehouse.storage import Storage, serialize

DATA = Path(__file__).resolve().parents[1] / "data"


class ObjectStore(Storage):
    def __init__(self):
        self.objects = {}

    def read(self, path):
        if path not in self.objects:
            raise FileNotFoundError(path)
        return self.objects[path]

    def write(self, path, data):
        if path in self.objects:
            raise FileExistsError(path)
        self.objects[path] = data


@skipUnless(DATA.exists(), "Supply the original three deliveries for Silver acceptance checks")
class SilverTests(TestCase):
    def setUp(self):
        self.store = ObjectStore()

    def prepare(self, batch, files=None):
        if files is None:
            _, files = delivery(DATA, batch)
        body = serialize(manifest(batch, files))
        for name, data in {**files, "manifest.json":body}.items():
            self.store.write(f"bronze/{batch}/{name}", data)
        return batch, f"{batch}/{uuid4().hex}", sha256(body).hexdigest()

    def execute(self, batch, files=None):
        args = self.prepare(batch, files)
        with redirect_stdout(StringIO()):
            run_silver(self.store, *args)
        attempt = args[1]
        report = self.store.document(f"control/{attempt}/silver.json")
        tables = read_tables(self.store, "silver", attempt, SILVER)
        self.assertIsNone(self.store.committed(batch))
        return report, tables

    def mark_verified(self, report):
        # Only the downstream verification gate can write this in AWS.
        marker = dict(batch=report["batch"], attempt=report["attempt"], verified=True, digest=report["digest"])
        self.store.write(f"control/{report['batch']}/verified.json", serialize(marker))

    def test_all_deliveries(self):
        expected = [
            ("day1", 18, 13, "18478500.00", (20,0,0), (13,0,0)),
            ("day2", 20, 14, "20376000.00", (2,1,0), (2,1,1)),
            ("day3", 19, 15, "22059000.00", (0,2,1), (2,1,1)),
        ]
        for batch, production, sales, net, orders_cdc, sales_cdc in expected:
            report, tables = self.execute(batch)
            self.assertEqual(len(tables), 7)
            self.assertEqual(len(tables["calendar"]), 75)
            self.assertEqual(len(tables["vehicles"]), 20)
            self.assertEqual(report["expected_completed"], production)
            self.assertEqual(report["active_sales"], sales)
            self.assertEqual(report["net_inr"], net)
            self.assertFalse(report["missing_references"])
            self.assertEqual(self.store.document(f"quarantine/{report['attempt']}/rejects.json"), [])
            for table, counts in [("production", orders_cdc), ("sales", sales_cdc)]:
                changes = report["changes"][table]
                self.assertEqual(tuple(changes[op] for op in ("INSERT","UPDATE","DELETE")), counts)
            orders = {row["production_order_id"]:row for row in tables["production"]}
            self.assertEqual(orders["PO00020"]["first_pass_flag"], None if batch == "day1" else 0)
            self.assertEqual(orders["PO00020"]["status"], "IN PROGRESS" if batch == "day1" else "COMPLETED")
            self.assertEqual(orders["PO00020"]["defect_count"], {"day1":None,"day2":1,"day3":2}[batch])
            self.mark_verified(report)
        self.assertTrue(orders["PO00018"]["deleted"])
        self.assertEqual({r["invoice_id"] for r in tables["sales"] if r["deleted"]}, {"INV00008","INV00010"})

    def test_unverified_predecessor_is_blocked(self):
        args = self.prepare("day2")
        with self.assertRaisesRegex(ValueError,"predecessor"):
            run_silver(self.store,*args)
        self.assertFalse(any(k.startswith("silver/") for k in self.store.objects))

    def test_duplicate_and_bad_money(self):
        _, files = delivery(DATA,"day1")
        lines = files["dealer_sales.csv"].splitlines()
        lines.append(lines[1])
        original = lines[2].split(b",")
        original[-2] = b"0"
        lines[2] = b",".join(original)
        files["dealer_sales.csv"] = b"\n".join(lines)
        report, _ = self.execute("day1",files)
        self.assertEqual(report["active_sales"], 12)
        rejects = self.store.document(f"quarantine/{report['attempt']}/rejects.json")
        self.assertEqual({r["reason"] for r in rejects}, {"Net mismatch", "Duplicate or superseded version"})

    def test_failed_write_has_no_report_and_new_attempt_recovers(self):
        batch, attempt, digest = self.prepare("day1")
        self.store.write(f"silver/vehicles/{attempt}/part.parquet", b"occupied")
        with self.assertRaises(FileExistsError):
            run_silver(self.store, batch, attempt, digest)
        self.assertNotIn(f"control/{attempt}/silver.json",self.store.objects)
        retry = f"{batch}/{uuid4().hex}"
        with redirect_stdout(StringIO()):
            run_silver(self.store, batch, retry, digest)
        self.assertEqual(self.store.document(f"control/{retry}/silver.json")["active_sales"],13)
