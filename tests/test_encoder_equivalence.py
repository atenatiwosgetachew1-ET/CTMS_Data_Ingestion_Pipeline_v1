"""Differential test: the optimised TopicEncoder.encode must match the pre-optimisation encoder."""
import json
import random
import unittest
from datetime import date
from decimal import Decimal
from collections import Counter
from itertools import islice
from pathlib import Path

import orjson

from benchmarks.phase1 import BANKS, synthetic_batches
from ctms_producer.contract.keys import _NULL_TOKENS, build_key
from ctms_producer.contract.producer import Message, Quarantine, TopicEncoder, number, reject_constant

ROOT = Path(__file__).resolve().parents[1]
TOPICS = json.loads((ROOT / "spec/topics.json").read_text())["topics"]
AS_OF = date(2026, 11, 1)
TS = "2026-11-01T14:22:05+03:00"


def reference_encode(self, source, *, transaction_dates=None):
    """TopicEncoder.encode as of 0d48cb5, before the hot-loop rewrite. Do not optimise."""
    """transaction_dates maps (bank, transaction_id) to source transaction timestamp."""
    if isinstance(source, (bytes, str)):
        try:
            if isinstance(source, bytes):
                source = source.decode("utf-8")
            source = json.loads(source, parse_float=Decimal, parse_constant=reject_constant)
        except (ValueError, UnicodeDecodeError, RecursionError) as exc:
            raise Quarantine("invalid_json") from exc
    if not isinstance(source, dict):
        raise Quarantine("expected_object")
    row, issues = {}, []
    seen = set()
    for column, value in source.items():
        field = self.aliases.get(column, column)
        kind = self.spec["fields"].get(field)
        if kind is None:
            issues.append(("unknown_field", column))
            continue
        if field in seen:
            raise Quarantine("mapping_collision", field)
        seen.add(field)
        if value is None or isinstance(value, str) and value.strip().lower() in _NULL_TOKENS:
            continue
        if isinstance(value, (dict, list, tuple)):
            raise Quarantine("nested_value", field)
        if kind == "number":
            try:
                value = number(value)
            except ValueError:
                issues.append(("invalid_number", field))
                continue
            limit = {"latitude": 90, "longitude": 180}.get(field)
            if limit and abs(value) > limit:
                issues.append(("invalid_coordinate", field))
                continue
        elif kind in {"date", "datetime"}:
            try:
                if not isinstance(value, str):
                    raise ValueError("expected date string")
                value = self._date(value, kind, self.month_first)
            except (ValueError, OverflowError):
                if field in self.spec["required"]:
                    raise Quarantine("invalid_date", field) from None
                issues.append(("invalid_date", field))
                continue
            if field in {"date_of_birth", "account_open_date", "last_kyc_date"} and value > self.as_of:
                issues.append(("future_date", field))
                continue
        elif not isinstance(value, str):
            raise Quarantine("invalid_text", field)
        row[field] = value.strip() if field in self.spec["key"] else value
    for field in self.spec["required"]:
        if field not in row:
            raise Quarantine("missing_required", field)
    if row["bank_id"] != self.bank:
        raise Quarantine("unexpected_bank", "bank_id")
    try:
        key = build_key(self.spec["key"], row)
    except ValueError as exc:
        raise Quarantine("invalid_identity") from exc
    if self.spec["table"] == "feature":
        related = (transaction_dates or {}).get((self.bank, row["transaction_id"]))
        try:
            if not isinstance(related, str):
                raise ValueError("missing transaction timestamp")
            expected = self._date(related, "datetime", self.month_first)
        except (ValueError, OverflowError):
            raise Quarantine("missing_transaction_reference") from None
        if row["transaction_date_time"] != expected:
            raise Quarantine("transaction_date_mismatch", "transaction_date_time")
    try:
        value = orjson.dumps(row)
    except orjson.JSONEncodeError as exc:
        raise Quarantine("unencodable_value") from exc
    return Message(key, value, tuple(issues))



def outcome(function, encoder, source, refs):
    try:
        message = function(encoder, source, transaction_dates=refs)
    except Quarantine as rejection:
        return ("quarantine", rejection.reason, rejection.field)
    except Exception as error:  # Unexpected errors must also match.
        return ("error", type(error).__name__)
    return ("message", message.key, message.value, message.issues)


ODD_VALUES = [None, "", " ", "N/A", " null ", "NONE", "-", "unknown ", "nil", "Unknown-1", "  Acc-9  ",
              "\u0394", 0, -1, 2**63, 2**64, 1.5, float("nan"), True, False, Decimal("1.10"),
              Decimal("1e400"), "12.50", "abc", "1e3", {"a": 1}, [1], (), "2020-01-01", "01/02/2020",
              "2026-11-01T14:22:05+03:00", "2099-01-01", "not-a-date", "91", "-181", 90, 180.0]


VALID = {"text": ["N/A", " T1 ", "T2", "Δ"], "number": [0, -3, 7, "12.50", Decimal("1.10"), 45.5],
         "date": ["2020-01-01", "01/02/2020", "2099-01-01"], "datetime": [TS, "2026-11-01 14:22:05"]}


class EncoderEquivalenceTests(unittest.TestCase):
    def assert_same(self, encoder, source, refs=None):
        self.assertEqual(outcome(TopicEncoder.encode, encoder, source, refs),
                         outcome(reference_encode, encoder, source, refs), source)

    def test_synthetic_feeds_match(self):
        for bank, topic, frame, refs in islice(synthetic_batches(8, include_invalid=True), 210):
            encoder = TopicEncoder(TOPICS[topic], bank, allowed_banks=BANKS, as_of=AS_OF)
            for row in frame.iter_rows(named=True):
                self.assert_same(encoder, row, refs)
                self.assert_same(encoder, orjson.dumps(row, default=str), refs)

    def test_adversarial_rows_match(self):
        rng = random.Random(20261224)
        seen = Counter()
        for topic, spec in TOPICS.items():
            fields = list(spec["fields"])
            aliases = {"Alias_" + fields[3]: fields[3], "Bank": "bank_id"}
            for options in ({}, {"aliases": aliases}, {"month_first": True}):
                encoder = TopicEncoder(spec, "B01", allowed_banks={"B01"}, as_of=AS_OF, **options)
                for _ in range(300):
                    row = {"bank_id": "B01"}
                    for field in fields:
                        if field == "bank_id":
                            continue
                        kind = spec["fields"][field]
                        roll = rng.random()
                        if roll < 0.004:
                            row[field] = rng.choice(ODD_VALUES)
                        elif field in spec["required"]:
                            row[field] = rng.choice(VALID[kind][1:] if kind == "text" else VALID[kind])
                        elif roll < 0.4:
                            row[field] = rng.choice(VALID[kind])
                    if rng.random() < 0.2:
                        row[rng.choice(["extra", "Alias_" + fields[3], "Bank"])] = rng.choice(ODD_VALUES)
                    if rng.random() < 0.03:
                        row["bank_id"] = "B02"
                    reference = row.get("transaction_id")
                    reference = reference.strip() if isinstance(reference, str) else str(reference)
                    refs = {("B01", reference): rng.choice([TS, "2020-01-01", None])}
                    self.assert_same(encoder, row, refs)
                    result = outcome(TopicEncoder.encode, encoder, row, refs)
                    seen["issues" if result[0] == "message" and result[3] else result[0]] += 1
                    for raw in (json.dumps(row, default=str), b"[1]", b"{bad", "NaN"):
                        self.assert_same(encoder, raw, refs)
        # Guard against a generator that only reaches early rejections.
        self.assertGreater(seen["message"], 500, seen)
        self.assertGreater(seen["issues"], 500, seen)
        self.assertGreater(seen["quarantine"], 500, seen)


if __name__ == "__main__":
    unittest.main()
