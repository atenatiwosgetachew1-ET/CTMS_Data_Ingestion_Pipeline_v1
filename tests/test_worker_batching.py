"""Per-chunk database batching in the worker, checked with fake connections and producers."""
from datetime import date
import json
from pathlib import Path
import unittest

from ctms_producer.contract.producer import TopicEncoder
from ctms_producer.pipeline.demo import BANKS
from ctms_producer.pipeline.planner import TOPICS
from ctms_producer.pipeline.worker import TransactionDates, referenced_transactions, send_chunk

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = json.loads((ROOT / "tests/fixtures/wire-examples.json").read_text())


def example(topic):
    return next(e["value"] for e in EXAMPLES if e["topic"] == topic)


class Result:
    def __init__(self, rows):
        self.rows = rows

    def fetchone(self):
        return self.rows[0] if self.rows else None

    def fetchall(self):
        return self.rows


class FakeConn:
    def __init__(self, dates=None):
        self.dates = dict(dates or {})  # (bank, transaction_id) -> stamp
        self.statements = []

    def execute(self, query, params=()):
        self.statements.append((" ".join(query.split()), params))
        if "transaction_id = ANY" in query:
            bank, ids = params
            return Result([(t, self.dates[bank, t]) for t in ids if (bank, t) in self.dates])
        if "SELECT stamp FROM transaction_dates" in query:
            stamp = self.dates.get(tuple(params))
            return Result([(stamp,)] if stamp else [])
        return Result([])

    def count(self, fragment):
        return sum(fragment in query for query, _ in self.statements)


class FakeProducer:
    def __init__(self):
        self.sent, self.callbacks = [], []

    def produce(self, topic, *, key, value, on_delivery):
        self.sent.append((topic, key, value))
        self.callbacks.append(on_delivery)

    def poll(self, timeout):
        return 0

    def flush(self, timeout):
        for callback in self.callbacks:
            callback(None, None)
        self.callbacks.clear()
        return 0


class Allowance:
    def acquire(self, *args):
        pass


def encoder(topic, bank="B01"):
    return TopicEncoder(TOPICS[topic], bank, allowed_banks=BANKS, as_of=date(2026, 11, 1))


class WorkerBatchingTest(unittest.TestCase):
    def test_transaction_dates_prefetch_and_fallback(self):
        conn = FakeConn({("B01", "T1"): "2026-11-01T05:00:00Z", ("B01", "T3"): "late"})
        refs = TransactionDates(conn, "B01", ["T1", "T2", "T1"])
        self.assertEqual(conn.count("ANY"), 1)
        self.assertEqual(refs.get(("B01", "T1")), "2026-11-01T05:00:00Z")
        self.assertEqual(conn.count("SELECT stamp"), 0)
        # Missing from the snapshot: looked up per row, so a later commit is still seen.
        self.assertIsNone(refs.get(("B01", "T2")))
        self.assertEqual(refs.get(("B01", "T3")), "late")
        self.assertEqual(conn.count("SELECT stamp"), 2)
        self.assertEqual(TransactionDates(FakeConn(), "B01", []).known, {})

    def test_referenced_transactions_tolerates_aliases_and_bad_rows(self):
        plain = encoder("ctms.fact.features")
        rows = [b'{"transaction_id": " T1 "}', b'{"transaction_id": 7}', b"not json", b"[1]", b'{"other": "x"}']
        self.assertEqual(referenced_transactions(rows, plain), {"T1"})
        aliased = TopicEncoder(TOPICS["ctms.fact.features"], "B01", allowed_banks=BANKS, as_of=date(2026, 11, 1),
                               aliases={"txn": "transaction_id"})
        self.assertEqual(referenced_transactions([b'{"txn": "T9"}'], aliased), {"T9"})

    def test_feature_chunk_uses_one_lookup_query(self):
        value = example("ctms.fact.features")
        stamp = value["transaction_date_time"]
        rows = [json.dumps({**value, "transaction_id": f"T{i % 3}"}).encode() for i in range(6)]
        conn = FakeConn({("B01", f"T{i}"): stamp for i in range(3)})
        producer = FakeProducer()
        counts, _ = send_chunk(conn, producer, encoder("ctms.fact.features"), "ctms.fact.features",
                               "sid", 0, rows, Allowance())
        self.assertEqual((counts["ack"], counts["rejected"]), (6, 0))
        self.assertEqual((conn.count("ANY"), conn.count("SELECT stamp")), (1, 0))

    def test_feature_with_unknown_transaction_is_still_quarantined(self):
        value = example("ctms.fact.features")
        conn = FakeConn()
        counts, _ = send_chunk(conn, FakeProducer(), encoder("ctms.fact.features"), "ctms.fact.features",
                               "sid", 0, [json.dumps(value).encode()], Allowance())
        self.assertEqual((counts["ack"], counts["rejected"]), (0, 1))
        reason = next(params for query, params in conn.statements if "INTO quarantine" in query)[3]
        self.assertEqual(reason, "missing_transaction_reference")

    def test_transaction_chunk_stages_dates_in_one_upsert(self):
        value = example("ctms.fact.transactions")
        stamps = ["2026-11-01T05:00:00Z", "2026-11-01T06:00:00Z", "2026-11-01T07:00:00Z"]
        rows = [json.dumps({**value, "transaction_id": tid, "transaction_date_time": stamp}).encode()
                for tid, stamp in (("T1", stamps[0]), ("T2", stamps[1]), ("T1", stamps[2]))]
        conn = FakeConn()
        producer = FakeProducer()
        counts, _ = send_chunk(conn, producer, encoder("ctms.fact.transactions"), "ctms.fact.transactions",
                               "sid", 0, rows, Allowance())
        self.assertEqual(counts["ack"], 3)
        self.assertEqual(len(producer.sent), 3)
        upserts = [params for query, params in conn.statements if "INTO staged_transaction_dates" in query]
        self.assertEqual(len(upserts), 1)
        sid, ids, staged = upserts[0]
        encoded = {json.loads(v)["transaction_id"]: json.loads(v)["transaction_date_time"] for _, _, v in producer.sent}
        self.assertEqual((sid, ids, staged), ("sid", ["T1", "T2"], [encoded["T1"], encoded["T2"]]))
        self.assertEqual(conn.count("ANY"), 0)


if __name__ == "__main__":
    unittest.main()
