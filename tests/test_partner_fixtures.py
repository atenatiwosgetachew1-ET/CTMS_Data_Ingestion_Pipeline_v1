"""Check the provisional partner examples offline against the producer's contract."""
import hashlib
import json
from pathlib import Path
import unittest

from ctms_producer.contract.keys import build_key

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "tests/fixtures"
TOPICS = json.loads((ROOT / "spec/topics.json").read_text())["topics"]


class PartnerFixtureTests(unittest.TestCase):
    def test_golden_keys(self):
        for example in json.loads((FIXTURES / "wire-examples.json").read_text()):
            with self.subTest(topic=example["topic"]):
                fields = TOPICS[example["topic"]]["key"]
                self.assertEqual(build_key(fields, example["value"]), example["key"].encode())

    def test_identity_preserves_case_and_rejects_ambiguous_values(self):
        fields = TOPICS["ctms.master.account"]["key"]
        row = {"bank_id": " B01", "account_number": " aBc "}
        self.assertEqual(build_key(fields, row), b"B01|aBc")
        for invalid in [None, "", " n/A ", "unknown", 42, "a|b"]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                build_key(fields, {**row, "account_number": invalid})

    def test_manifest_and_consumer_report_agree(self):
        base = FIXTURES / "partner"
        event = json.loads((base / "gateway-event.json").read_bytes())
        manifest = (base / event["manifest_uri"]).read_bytes()
        self.assertEqual(hashlib.sha256(manifest).hexdigest(), event["checksum_sha256"])
        self.assertEqual(event["category"], "transactions")
        topic = "ctms.fact.transactions"
        keys = set()
        rows_read = 0
        for chunk in json.loads(manifest)["chunks"]:
            payload = (base / chunk["uri"]).read_bytes()
            self.assertEqual(hashlib.sha256(payload).hexdigest(), chunk["checksum_sha256"])
            lines = payload.splitlines()
            self.assertEqual(len(lines), chunk["expected_rows"])
            for line in lines:
                row = json.loads(line)
                self.assertEqual(row["bank_id"], event["bank_id"])
                self.assertEqual(row["transaction_date_time"][:10], event["business_date"])
                keys.add(build_key(TOPICS[topic]["key"], row))
            rows_read += len(lines)
        self.assertEqual(rows_read, event["expected_rows"])
        self.assertLess(len(keys), rows_read)
        report = json.loads((base / "consumer-report.json").read_bytes())
        self.assertEqual(report["feeds"], [dict(bank_id=event["bank_id"], topic=topic,
                         business_date=event["business_date"], distinct_landed_keys=len(keys),
                         quarantined_rows=0, invalid_date_rows=0)])
