import json
import random
import unittest
from datetime import date
from itertools import islice
from pathlib import Path

import polars as pl

from benchmarks.phase1 import BANKS, synthetic_batches
from ctms_producer.contract.dates import normalize_date
from ctms_producer.contract.producer import Message, Quarantine, TopicEncoder

ROOT = Path(__file__).resolve().parents[1]
TOPICS = json.loads((ROOT / "spec/topics.json").read_text())["topics"]
AS_OF = date(2026, 11, 1)
TX = "ctms.fact.transactions"
FEATURE = "ctms.fact.features"
ACCOUNT = "ctms.master.account"
ACCOUNT_ROW = {"bank_id": "B01", "account_number": "Acc-1"}
TS = "2026-11-01T14:22:05+03:00"


def encoder(topic, **options):
    return TopicEncoder(TOPICS[topic], "B01", allowed_banks={"B01"}, as_of=AS_OF, **options)


class ProducerTests(unittest.TestCase):
    def test_wire_examples_through_encoder(self):
        examples = json.loads((ROOT / "tests/fixtures/wire-examples.json").read_text())
        refs = {("B01", "T-001"): TS}
        for example in examples:
            with self.subTest(topic=example["topic"]):
                result = encoder(example["topic"]).encode(example["value"], transaction_dates=refs)
                self.assertEqual(result.key.decode(), example["key"])
                expected = dict(example["value"])
                if "account_open_date" in expected:
                    expected["account_open_date"] = "2019-03-15"
                self.assertEqual(json.loads(result.value), expected)
                self.assertFalse(result.issues)

    def test_gotchas_and_required_fields(self):
        acc = encoder(ACCOUNT)
        for source, reason in [
            (b'{"id":"1",}', "invalid_json"), (b"garbage", "invalid_json"),
            ([ACCOUNT_ROW], "expected_object"), (None, "expected_object"),
            ({"payload": ACCOUNT_ROW}, "missing_required"),
            ({**ACCOUNT_ROW, "acct_name": {}}, "nested_value"),
            ({**ACCOUNT_ROW, "acct_name": []}, "nested_value"),
            ({**ACCOUNT_ROW, "acct_name": 3}, "invalid_text"),
            ({**ACCOUNT_ROW, "bank_id": "B02"}, "unexpected_bank"),
            ({**ACCOUNT_ROW, "account_number": "a|b"}, "invalid_identity"),
        ]:
            with self.subTest(reason=reason), self.assertRaises(Quarantine) as ctx:
                acc.encode(source)
            self.assertEqual(ctx.exception.reason, reason)
        for topic, spec in TOPICS.items():
            for missing in spec["required"]:
                row = dict.fromkeys(spec["required"], "ID")
                row.update(bank_id="B01", transaction_date_time=TS)
                del row[missing]
                with self.subTest(topic=topic, missing=missing), self.assertRaises(Quarantine) as ctx:
                    encoder(topic).encode(row)
                self.assertEqual(ctx.exception.field, missing)
        with self.assertRaisesRegex(ValueError, "unregistered"):
            TopicEncoder(TOPICS[TX], "XX", allowed_banks={"B01"}, as_of=AS_OF)

    def test_dates(self):
        cases = [
            ("2026-11-01T14:22:05.123456789+0300", "2026-11-01T14:22:05.123456789+03:00"),
            ("2026-11-01 07:00:00Z", "2026-11-01T07:00:00Z"),
            ("01.11.2026 10:15", "2026-11-01T10:15:00"),
            ("01-NOV-2026 10:00 PM", "2026-11-01T22:00:00"),
            ("Nov 1, 2026", "2026-11-01T00:00:00"), ("2026/11/01", "2026-11-01T00:00:00"),
            ("20261101", "2026-11-01T00:00:00"), ("20261101101530", "2026-11-01T10:15:30"),
            ("1704067200", "2024-01-01T00:00:00Z"), ("1704067200123", "2024-01-01T00:00:00.123000Z"),
        ]
        for value, expected in cases:
            with self.subTest(value=value):
                self.assertEqual(normalize_date(value, "datetime"), expected)
        self.assertEqual(normalize_date("01/11/2026", "date", month_first=True), "2026-01-11")
        for value in ("01-NOV-90", "pending", "31/02/2026", "2026-11-01T01:00+03:99"):
            with self.assertRaises(ValueError):
                normalize_date(value, "date")
        result = encoder(ACCOUNT).encode({**ACCOUNT_ROW, "account_open_date": "2099-01-01", "balance_date": "soon"})
        self.assertEqual(set(result.issues), {("future_date", "account_open_date"), ("invalid_date", "balance_date")})

    def test_feature_reference_and_coordinates(self):
        feature = encoder(FEATURE)
        row = {"bank_id": "B01", "transaction_id": "ID", "transaction_date_time": TS,
               "latitude": 91, "longitude": "-180"}
        for refs, reason in [({}, "missing_transaction_reference"),
                             ({("B01", "ID"): "2026-11-02"}, "transaction_date_mismatch")]:
            with self.assertRaises(Quarantine) as ctx:
                feature.encode(row, transaction_dates=refs)
            self.assertEqual(ctx.exception.reason, reason)
        good = feature.encode(row, transaction_dates={("B01", "ID"): TS})
        self.assertEqual(good.issues, (("invalid_coordinate", "latitude"),))
        self.assertEqual(json.loads(good.value)["longitude"], -180)
        with self.assertRaises(Quarantine) as ctx:
            encoder(TX).encode({**row, "transaction_date_time": "31/02/2026"})
        self.assertEqual(ctx.exception.reason, "invalid_date")

    def test_counted_fields_and_collisions(self):
        acc = encoder(ACCOUNT, aliases={"balance": "account_balance"})
        value = json.loads(acc.encode({**ACCOUNT_ROW, "balance": "1500.75", "acct_name": None}).value)
        self.assertEqual(value, {**ACCOUNT_ROW, "account_balance": 1500.75})
        for invalid in [True, float("inf"), [], "NaN", "bad", "0.1234567890123456789"]:
            if isinstance(invalid, list):
                with self.assertRaises(Quarantine):
                    acc.encode({**ACCOUNT_ROW, "balance": invalid})
                continue
            result = acc.encode({**ACCOUNT_ROW, "balance": invalid, "typo": "text"})
            self.assertEqual(json.loads(result.value), ACCOUNT_ROW)
            self.assertEqual(set(result.issues), {("invalid_number", "account_balance"), ("unknown_field", "typo")})
        with self.assertRaises(Quarantine):
            acc.encode({**ACCOUNT_ROW, "balance": 1, "account_balance": 2})

    def test_batch_keeps_source_order_and_reasons(self):
        frame = pl.DataFrame({"bank_id": ["B01"] * 3, "account_number": ["Id", " N/a ", "id"], "extra": [1, 2, 3]})
        first, rejected, third = encoder(ACCOUNT).encode_batch(frame)
        self.assertEqual((first.key, third.key), (b"B01|Id", b"B01|id"))
        self.assertEqual(first.issues, (("unknown_field", "extra"),))
        self.assertEqual(rejected.reason, "missing_required")

    def test_generator_covers_210_feeds_and_injected_rejections(self):
        feeds = set()
        for bank, topic, frame, refs in islice(synthetic_batches(2, include_invalid=True), 210):
            feeds.add((bank, topic))
            enc = TopicEncoder(TOPICS[topic], bank, allowed_banks=BANKS, as_of=AS_OF)
            rejected, good = enc.encode_batch(frame, transaction_dates=refs)
            self.assertEqual(rejected.reason, "missing_required")
            self.assertIsInstance(good, Message)
            self.assertFalse(good.issues)
        self.assertEqual(len(feeds), 210)

    def test_seeded_round_trip_properties(self):
        rng = random.Random(145)
        for topic, spec in TOPICS.items():
            enc = encoder(topic)
            for index in range(45):
                row = {}
                for field, kind in spec["fields"].items():
                    if field not in spec["required"] and rng.random() < 0.7:
                        continue
                    row[field] = {"text": "Δ-" + str(index), "number": rng.randint(-50, 50),
                                  "date": "2020-01-01", "datetime": TS}[kind]
                row["bank_id"] = "B01"
                refs = {("B01", row.get("transaction_id")): TS}
                msg = enc.encode(row, transaction_dates=refs)
                self.assertIsInstance(msg, Message)
                decoded = json.loads(msg.value)
                self.assertEqual(msg.key.decode(), "|".join(decoded[k] for k in spec["key"]))
                self.assertEqual(decoded, row)
