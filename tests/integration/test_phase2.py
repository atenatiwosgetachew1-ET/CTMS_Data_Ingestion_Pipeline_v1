"""Run explicitly against the disposable Compose stack after check-dev.sh."""
from collections import defaultdict
from hashlib import sha256
import json
from pathlib import Path
import shutil
import tempfile
import time
import unittest
import uuid

from confluent_kafka import Consumer, TopicPartition
import psycopg
from psycopg import sql

from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.planner import ROOT, TOPICS, register
from ctms_producer.pipeline.worker import process


class PhaseTwoTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        shutil.copytree(ROOT / "tests/fixtures/partner", self.root, dirs_exist_ok=True)
        self.event = json.loads((self.root / "gateway-event.json").read_text())
        self.db = psycopg.connect(DSN, autocommit=True)
        self.addCleanup(self.db.close)
        schema = sql.Identifier("phase2_" + uuid.uuid4().hex)
        self.db.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        self.addCleanup(self.db.execute, sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
        self.db.execute(sql.SQL("SET search_path TO {}").format(schema))
        self.db.execute(SCHEMA.read_text())

    def stage(self, topic, rows):
        category = topic.split(".")[-1]
        uri = category + ".ndjson"
        data = b"".join(json.dumps(row).encode() + b"\n" for row in rows)
        (self.root / uri).write_bytes(data)
        manifest = json.dumps({"chunks": [dict(uri=uri, checksum_sha256=sha256(data).hexdigest(),
                                                expected_rows=len(rows))]}).encode()
        manifest_uri = category + ".manifest"
        (self.root / manifest_uri).write_bytes(manifest)
        return {**self.event, "event_id": category + "-event", "submission_id": category + "-submission",
                "category": category, "manifest_uri": manifest_uri, "expected_rows": len(rows),
                "checksum_sha256": sha256(manifest).hexdigest()}

    def test_one_bank_six_topics(self):
        consumer = Consumer({"bootstrap.servers": BROKER, "group.id": uuid.uuid4().hex,
                             "enable.auto.commit": False, "allow.auto.create.topics": False})
        self.addCleanup(consumer.close)
        partitions = []
        for topic in TOPICS:
            metadata = consumer.list_topics(topic, timeout=10).topics[topic]
            self.assertIsNone(metadata.error)
            for pid in metadata.partitions:
                tp = TopicPartition(topic, pid)
                _, high = consumer.get_watermark_offsets(tp, timeout=10)
                partitions.append(TopicPartition(topic, pid, high))
        consumer.assign(partitions)

        examples = json.loads((ROOT / "tests/fixtures/wire-examples.json").read_text())
        expected = defaultdict(list)
        producer = new_producer()
        for topic, spec in TOPICS.items():
            rows = [dict(e["value"]) for e in examples if e["topic"] == topic]
            if spec["table"] == "transaction":
                event = self.event
                rows = [json.loads(line) for line in (self.root / "transactions.jsonl").read_text().splitlines()]
            else:
                if spec["table"] == "feature":
                    rows[0]["transaction_date_time"] = "2026-11-01T14:22:05Z"
                event = self.stage(topic, rows)
            sid = register(self.db, self.root, event, BANKS)
            self.assertEqual(register(self.db, self.root, event, BANKS), sid)
            self.assertEqual(register(self.db, self.root, {**event, "event_id": sid + "-repeat"}, BANKS), sid)
            self.assertTrue(process(self.db, self.root, sid, producer, BANKS))
            self.assertFalse(process(self.db, self.root, sid, producer, BANKS))
            state = self.db.execute("SELECT state,acknowledged,rejected FROM submissions WHERE id=%s",
                                    (sid,)).fetchone()
            self.assertEqual(state, ("committed", len(rows), 0))
            for row in rows:
                key = "|".join(row[field] for field in spec["key"])
                if "account_open_date" in row:
                    row["account_open_date"] = "2019-03-15"
                expected[topic, key].append(row)

        # Read the precise offset window written by this trial, including any unexpected duplicates.
        remaining = sum(consumer.get_watermark_offsets(tp, timeout=10)[1] - tp.offset for tp in partitions)
        actual = defaultdict(list)
        deadline = time.monotonic() + 30
        while remaining and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is None:
                continue
            self.assertIsNone(message.error())
            actual[message.topic(), message.key().decode()].append(json.loads(message.value()))
            remaining -= 1
        self.assertEqual(remaining, 0)
        self.assertEqual(dict(actual), dict(expected))
        feed, = json.loads((self.root / "consumer-report.json").read_text())["feeds"]
        landed = {key for (topic, key), rows in actual.items() if topic == feed["topic"]
                  and rows[-1]["bank_id"] == feed["bank_id"]
                  and rows[-1]["transaction_date_time"][:10] == feed["business_date"]}
        self.assertEqual(len(landed), feed["distinct_landed_keys"])

    def test_quarantine_and_registration_conflicts(self):
        event = self.stage("ctms.master.account", [{"bank_id": "B01"}, {"bank_id": "B01", "account_number": "A"}])
        sid = register(self.db, self.root, event, BANKS)
        with self.assertRaises(ValueError):
            register(self.db, self.root, {**event, "checksum_sha256": "0" * 64}, BANKS)
        process(self.db, self.root, sid, new_producer(), BANKS)
        self.assertEqual(self.db.execute("SELECT acknowledged,rejected FROM submissions").fetchone(), (1, 1))
        self.assertEqual(self.db.execute("SELECT ordinal,line_number,reason,field_name FROM quarantine").fetchone(),
                         (0, 1, "missing_required", "account_number"))

    def test_corruption_and_delivery_failure(self):
        path = self.root / "transactions.jsonl"
        original = path.read_bytes()
        path.write_bytes(b"broken")
        with self.assertRaisesRegex(ValueError, "checksum"):
            register(self.db, self.root, self.event, BANKS)
        self.assertEqual(self.db.execute("SELECT count(*) FROM submissions").fetchone(), (0,))
        path.write_bytes(original)
        sid = register(self.db, self.root, self.event, BANKS)
        path.write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "checksum"):
            process(self.db, self.root, sid, new_producer(), BANKS)
        self.assertEqual(self.db.execute("SELECT state FROM submissions").fetchone(), ("parked",))

        class FailedDelivery:
            def poll(self, timeout):
                pass

            def produce(self, topic, *, key, value, on_delivery):
                on_delivery("synthetic broker rejection", None)

            def flush(self, timeout):
                return 0

        event = self.stage("ctms.master.account", [{"bank_id": "B01", "account_number": "A"}])
        sid = register(self.db, self.root, event, BANKS)
        with self.assertRaisesRegex(RuntimeError, "accounting"):
            process(self.db, self.root, sid, FailedDelivery(), BANKS)
        self.assertFalse(process(self.db, self.root, sid, FailedDelivery(), BANKS))
        self.assertEqual(self.db.execute("SELECT state,acknowledged FROM submissions WHERE id=%s",
                                         (sid,)).fetchone(), ("parked", 0))
