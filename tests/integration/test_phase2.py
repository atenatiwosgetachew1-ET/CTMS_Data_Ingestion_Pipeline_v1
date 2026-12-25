"""Run explicitly against the disposable Compose stack after check-dev.sh."""
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
from hashlib import sha256
import json
from pathlib import Path
from threading import Barrier
import shutil
import tempfile
import threading
from urllib.parse import quote
from urllib.request import urlopen
import dataclasses
import time
import unittest
from unittest.mock import patch
import uuid

from confluent_kafka import Consumer, Producer, TopicPartition
import psycopg
from psycopg import sql

from ctms_producer.pipeline.backfill import admit_next, plan_months
from ctms_producer.pipeline.claims import begin_delivery, reserve
from ctms_producer.pipeline.controls import lane_status, set_paused
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.feeds import daily_report, schedule_day
from ctms_producer.pipeline.health import check_health
from ctms_producer.pipeline.migrate import SchemaError, apply as apply_migrations, ensure_current, migrations, prepare, status as migration_status
from ctms_producer.config import isolated_dev
from ctms_producer.observability import METRICS, serve_metrics
from ctms_producer.service import run as run_service
from ctms_producer.pipeline.limits import configure_limit, take_tokens
from ctms_producer.pipeline.planner import ROOT, TOPICS, checked_rows, register
from ctms_producer.pipeline.reconciliation import import_report, window_time
from ctms_producer.pipeline.rollout import review
from ctms_producer.pipeline.recovery import release_unsent
from ctms_producer.pipeline.worker import process, process_reserved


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

    def stage(self, topic, rows, *, bank="B01", version=1):
        category = topic.split(".")[-1]
        stem = f"{bank}-{category}-v{version}"
        uri = stem + ".ndjson"
        data = b"".join(json.dumps(row).encode() + b"\n" for row in rows)
        (self.root / uri).write_bytes(data)
        manifest = json.dumps({"chunks": [dict(uri=uri, checksum_sha256=sha256(data).hexdigest(),
                                                expected_rows=len(rows))]}).encode()
        manifest_uri = stem + ".manifest"
        (self.root / manifest_uri).write_bytes(manifest)
        return {**self.event, "event_id": stem + "-event", "submission_id": stem + "-submission",
                "bank_id": bank, "submission_version": version,
                "category": category, "manifest_uri": manifest_uri, "expected_rows": len(rows),
                "checksum_sha256": sha256(manifest).hexdigest()}

    def test_daily_feed_arrivals_and_corrections(self):
        day = date.fromisoformat(self.event["business_date"])
        tomorrow = day + timedelta(days=1)
        now = self.db.execute("SELECT clock_timestamp()").fetchone()[0]
        cutoff = now - timedelta(hours=1)
        with self.assertRaisesRegex(ValueError, "no expectations"):
            daily_report(self.db, day)
        with self.assertRaisesRegex(ValueError, "UTC offset"):
            schedule_day(self.db, day, cutoff.replace(tzinfo=None))
        schedule_day(self.db, day, cutoff)
        schedule_day(self.db, day, cutoff)
        with self.assertRaisesRegex(ValueError, "different deadline"):
            schedule_day(self.db, day, now)
        schedule_day(self.db, tomorrow, now + timedelta(days=1))

        topic = "ctms.master.account"
        empty = {**self.stage(topic, []), "bank_id": "B35"}
        sid = register(self.db, self.root, empty, BANKS)
        self.assertTrue(process(self.db, self.root, sid, new_producer(), BANKS))
        rows = daily_report(self.db, day)
        self.assertEqual(len(rows), 210)
        self.assertEqual({(row["bank"], row["topic"]) for row in rows},
                         {(bank, name) for bank in BANKS for name in TOPICS})
        arrived, = [row for row in rows if row["arrival_status"] != "missing"]
        self.assertEqual((arrived["bank"], arrived["topic"], arrived["delivery_state"],
                          arrived["arrival_status"], arrived["expected_rows"]),
                         ("B35", topic, "committed", "late", 0))
        self.assertTrue(all(row["expected_rows"] is None for row in rows if row["arrival_status"] == "missing"))
        self.assertEqual({row["arrival_status"] for row in daily_report(self.db, tomorrow)}, {"expected"})

        # Reproduce an on-time first receipt followed by a late, nonempty correction.
        self.db.execute("UPDATE submissions SET registered_at=%s WHERE id=%s", (cutoff, sid))
        corrected = {**self.stage(topic, [{"bank_id": "B35", "account_number": "A"}]),
                     "submission_version": 2, "bank_id": "B35", "event_id": "e2", "submission_id": "s2"}
        register(self.db, self.root, corrected, BANKS)
        def current_feed():
            return next(row for row in daily_report(self.db, day) if row["submission_id"] == "s2")

        latest = current_feed()
        self.assertEqual((latest["arrival_status"], latest["version"], latest["expected_rows"],
                          latest["delivery_state"]), ("on_time", 2, 1, "pending"))
        # Pre-registry submissions have no trustworthy arrival timestamp, even after reapplying DDL.
        self.db.execute("UPDATE submissions SET registered_at=NULL WHERE id=%s", (sid,))
        self.db.execute(SCHEMA.read_text())
        self.assertEqual(current_feed()["arrival_status"], "unknown")

    def open_readback(self):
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
        return consumer, partitions

    def read_deliveries(self, consumer, partitions):
        # Each test owns the isolated broker while reading its offset window.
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
        return actual

    def test_one_bank_six_topics(self):
        consumer, partitions = self.open_readback()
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
                if spec["table"] == "feature":
                    event["transaction_dependencies"] = [dict(submission_id=self.event["submission_id"], version=1)]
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

        actual = self.read_deliveries(consumer, partitions)
        self.assertEqual(dict(actual), dict(expected))
        feed, = json.loads((self.root / "consumer-report.json").read_text())["feeds"]
        landed = {key for (topic, key), rows in actual.items() if topic == feed["topic"]
                  and rows[-1]["bank_id"] == feed["bank_id"]
                  and rows[-1]["transaction_date_time"][:10] == feed["business_date"]}
        self.assertEqual(len(landed), feed["distinct_landed_keys"])

    def test_full_business_day(self):
        template = json.loads((self.root / "consumer-report.json").read_text())
        day = date.fromisoformat(self.event["business_date"])
        morning, evening = window_time(template["window_start"]), window_time(template["window_end"])
        schedule_day(self.db, day, morning - timedelta(minutes=30))
        examples = {}
        for example in json.loads((ROOT / "tests/fixtures/wire-examples.json").read_text()):
            examples.setdefault(example["topic"], example)
        grid = [(bank, topic) for bank in BANKS for topic in examples]
        self.assertEqual(set(examples), set(TOPICS))
        self.assertEqual(len(grid), 210)

        account = "ctms.master.account"
        missing, late, empty = ("B35", account), ("B34", account), ("B33", account)
        omitted, corrected = ("B32", account), ("B31", account)
        unreported_correction, mismatch = ("B30", account), ("B29", account)
        producer = new_producer()

        def run_window(run_id, start, end, feeds, corrections, omissions):
            reader = self.open_readback()
            submitted = []
            expected_keys = set()
            for bank, topic in feeds:
                identity = (bank, topic)
                example = examples[topic]
                value = {**example["value"], "bank_id": bank}
                if "transaction_date_time" in value:
                    value["transaction_date_time"] = day.isoformat() + "T05:00:00Z"
                if identity in corrections:
                    value["account_balance"] = 9.75
                rows = [] if identity == empty else [value]
                event = self.stage(topic, rows, bank=bank, version=2 if identity in corrections else 1)
                if topic == "ctms.fact.features":
                    event["transaction_dependencies"] = [dict(submission_id=f"{bank}-transactions-v1-submission", version=1)]
                sid = register(self.db, self.root, event, BANKS)
                self.assertTrue(process(self.db, self.root, sid, producer, BANKS))
                submitted.append(sid)
                if rows:
                    expected_keys.add((topic, bank + "|" + example["key"].split("|", 1)[1]))

            # Move only this test schema's worker timestamps onto the fixture's historical clock.
            receipt = end - timedelta(hours=1)
            self.db.execute("""
                UPDATE submissions SET registered_at=%s, delivery_started_at=%s, delivery_finished_at=%s
                WHERE id=ANY(%s)
            """, (receipt, receipt + timedelta(seconds=1), receipt + timedelta(seconds=2), submitted))
            observed = self.read_deliveries(*reader)
            self.assertEqual(set(observed), expected_keys)
            landed = defaultdict(set)
            for (topic, key), values in observed.items():
                value, = values
                bank = value["bank_id"]
                self.assertEqual(bank, key.split("|", 1)[0])
                landed[bank, topic].add(key)
                if topic == account:
                    expected_balance = 9.75 if (bank, topic) in corrections else examples[topic]["value"]["account_balance"]
                    self.assertEqual(value["account_balance"], expected_balance)

            report_rows = []
            for bank, topic in feeds:
                if (bank, topic) in omissions:
                    continue
                distinct = len(landed[bank, topic])
                if (bank, topic) == mismatch:
                    distinct += 1  # Inject one consumer-side discrepancy.
                report_rows.append({**template["feeds"][0], "bank_id": bank, "topic": topic,
                                    "distinct_landed_keys": distinct})
            report = dict(run_id=run_id, window_start=start.isoformat(), window_end=end.isoformat(), feeds=report_rows)
            results = import_report(self.db, report)
            self.assertEqual(len(results), len(report_rows))
            for result in results:
                identity = (result["bank_id"], result["topic"])
                self.assertEqual(result["status"], "mismatch" if identity == mismatch else "matched", identity)

        morning_feeds = [identity for identity in grid if identity not in (missing, late)]
        run_window("day-am", morning - timedelta(hours=12), morning, morning_feeds, set(), {omitted})
        morning_grid = daily_report(self.db, day)
        self.assertEqual({(r["bank"], r["topic"]) for r in morning_grid if r["arrival_status"] == "missing"},
                         {missing, late})
        run_window("day-pm", morning, evening, [late, corrected, unreported_correction],
                   {corrected, unreported_correction}, {unreported_correction})

        final = daily_report(self.db, day)
        self.assertEqual(len(final), 210)
        self.assertEqual({(r["bank"], r["topic"]) for r in final}, set(grid))
        for row in final:
            identity = (row["bank"], row["topic"])
            with self.subTest(feed=identity):
                if identity == missing:
                    self.assertEqual(row["arrival_status"], "missing")
                    for field in ("submission_id", "delivery_state", "expected_rows", "last_report_id", "last_report_status"):
                        self.assertIsNone(row[field])
                    continue
                self.assertEqual(row["arrival_status"], "late" if identity == late else "on_time")
                self.assertEqual(row["delivery_state"], "committed")
                self.assertEqual(row["expected_rows"], 0 if identity == empty else 1)
                self.assertEqual(row["version"], 2 if identity in (corrected, unreported_correction) else 1)
                if identity == omitted:
                    self.assertIsNone(row["last_report_id"])
                    self.assertIsNone(row["last_report_status"])
                    continue
                self.assertEqual(row["last_report_id"], "day-pm" if identity in (late, corrected) else "day-am")
                self.assertEqual(row["last_report_version"], 2 if identity == corrected else 1)
                self.assertEqual(row["last_report_status"], "mismatch" if identity == mismatch else "matched")

    def test_pilot_week_and_wave_progression(self):
        pilot = ["B01", "B02"]
        wave = ["B03", "B04", "B05", "B06", "B07"]
        producer = new_producer()
        first = date.fromisoformat(self.event["business_date"])
        examples = {}
        for example in json.loads((ROOT / "tests/fixtures/wire-examples.json").read_text()):
            examples.setdefault(example["topic"], example)
        for index in range(7):
            day = first + timedelta(days=index)
            banks = pilot + (wave if index >= 4 else [])
            start = self.db.execute("SELECT clock_timestamp()").fetchone()[0]
            schedule_day(self.db, day, start + timedelta(hours=1))
            reader = self.open_readback()
            expected = {}
            for bank in banks:
                version = index + 1 if bank in pilot else index - 3
                for topic, spec in TOPICS.items():
                    example = examples[topic]
                    value = {**example["value"], "bank_id": bank}
                    if "transaction_id" in value:
                        value.update(transaction_id=f"T-{index}", transaction_date_time=f"{day}T05:00:00Z")
                    event = self.stage(topic, [value], bank=bank, version=version)
                    event["business_date"] = day.isoformat()
                    if spec["table"] == "feature":
                        event["transaction_dependencies"] = [
                            dict(submission_id=f"{bank}-transactions-v{version}-submission", version=version)]
                    sid = register(self.db, self.root, event, BANKS)
                    self.assertTrue(process(self.db, self.root, sid, producer, BANKS))
                    if "account_open_date" in value:
                        value["account_open_date"] = "2019-03-15"
                    key = "|".join(value[field] for field in spec["key"])
                    expected[topic, key] = [value]
            actual = self.read_deliveries(*reader)
            self.assertEqual(actual, expected)
            end = self.db.execute("SELECT clock_timestamp()").fetchone()[0]
            feeds = [dict(bank_id=values[0]["bank_id"], topic=topic, business_date=day.isoformat(),
                          distinct_landed_keys=1, quarantined_rows=0, invalid_date_rows=0)
                     for (topic, _), values in actual.items()]
            results = import_report(self.db, dict(run_id=f"sample-{day}", window_start=start.isoformat(),
                                                  window_end=end.isoformat(), feeds=feeds))
            self.assertTrue(all(r["status"] == "matched" for r in results))
            if index == 5:
                self.assertFalse(review(self.db, "pilot", pilot, day)["ready_for_review"])
                self.assertFalse(review(self.db, "wave", wave, day)["ready_for_review"])
        for stage, cohort in (("pilot", pilot), ("wave", wave)):
            result = review(self.db, stage, cohort, day)
            self.assertTrue(result["ready_for_review"], result)
        self.assertFalse(review(self.db, "fleet", BANKS, day)["ready_for_review"])
        correction = self.stage("ctms.master.account", [], bank=wave[0], version=4)
        correction["business_date"] = day.isoformat()
        register(self.db, self.root, correction, BANKS)
        issues = review(self.db, "wave", wave, day)["days"][-1]["issues"]
        self.assertEqual([(issue["bank"], issue["topic"]) for issue in issues],
                         [(wave[0], "ctms.master.account")])
        self.assertIn("unreconciled", issues[0]["reasons"])

    def history_plan(self, bank, dates):
        example = next(e["value"] for e in json.loads((ROOT / "tests/fixtures/wire-examples.json").read_text())
                       if e["topic"] == "ctms.master.account")
        events = []
        for version, day in enumerate(dates, start=1):
            row = {**example, "bank_id": bank, "account_number": f"H-{version}"}
            events.append({**self.stage("ctms.master.account", [row], bank=bank, version=version),
                           "business_date": day})
        return events

    def deliver_and_reconcile(self, events, run_id):
        producer = new_producer()
        start = self.db.execute("SELECT clock_timestamp()").fetchone()[0]
        for event in events:
            self.assertTrue(process(self.db, self.root, event["submission_id"], producer, BANKS))
        end = self.db.execute("SELECT clock_timestamp()").fetchone()[0]
        feeds = [dict(bank_id=e["bank_id"], topic="ctms.master.account", business_date=e["business_date"],
                      distinct_landed_keys=1, quarantined_rows=0, invalid_date_rows=0) for e in events]
        results = import_report(self.db, dict(run_id=run_id, window_start=start.isoformat(),
                                              window_end=end.isoformat(), feeds=feeds))
        self.assertEqual([r["status"] for r in results], ["matched"] * len(events))

    def test_backfill_admits_one_reconciled_month_at_a_time(self):
        bank = "B09"
        events = self.history_plan(bank, ["2026-09-05", "2026-09-20", "2026-10-03"])
        september, october = events[:2], events[2:]
        capacity = dict(backlog=0, drain_per_second=1, reserve_seconds=10)
        registered = lambda: [sid for sid, in self.db.execute(
            "SELECT id FROM submissions WHERE bank=%s ORDER BY version", (bank,))]

        # The plan must be one bank's complete, chronological, consecutively versioned history.
        self.assertEqual({m: [e["submission_id"] for e in c] for m, c in plan_months(events)[1].items()},
                         {"2026-09": [e["submission_id"] for e in september],
                          "2026-10": [october[0]["submission_id"]]})
        for broken in ([events[1], events[0], events[2]], events[:1] + events[2:],
                       events[:2] + [{**events[2], "bank_id": "B10"}], []):
            with self.assertRaises(ValueError):
                plan_months(broken)

        # No admission without a bank allowance below the global limit and a measured drain rate.
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=3600, **capacity),
                         {"state": "hold", "month": "2026-09", "reason": "missing_live_reserve_or_drain"})
        configure_limit(self.db, "global", 100)
        configure_limit(self.db, bank, 100)
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=3600, **capacity)["reason"],
                         "missing_live_reserve_or_drain")
        configure_limit(self.db, bank, 10)
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=3600,
                                    **{**capacity, "drain_per_second": 0})["reason"],
                         "missing_live_reserve_or_drain")
        self.assertEqual(registered(), [])

        # Two rows: one second to send at 10/s plus two seconds to drain at 1/s, plus 10 reserve seconds.
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=13, **capacity),
                         {"state": "hold", "month": "2026-09", "reason": "retention_headroom"})
        self.assertEqual(registered(), [])
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=14, **capacity),
                         {"state": "admitted", "month": "2026-09", "expected_rows": 2})
        self.assertEqual(registered(), [e["submission_id"] for e in september])

        # The next month waits for delivery and a clean, covering consumer comparison.
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=14, **capacity),
                         {"state": "hold", "month": "2026-09", "reason": "awaiting_clean_reconciliation"})
        self.deliver_and_reconcile(september, "backfill-2026-09")
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=14, **capacity),
                         {"state": "admitted", "month": "2026-10", "expected_rows": 1})
        self.deliver_and_reconcile(october, "backfill-2026-10")
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=14, **capacity),
                         {"state": "complete", "months": 2})

        # A retry rechecks the staged descriptors of registered submissions.
        tampered = [*events[:2], {**events[2], "expected_rows": 2}]
        with self.assertRaisesRegex(ValueError, "conflicting submission"):
            admit_next(self.db, self.root, tampered, retention_seconds=14, **capacity)

        # Work registered outside the plan stops further admission for the bank.
        extra = {**self.stage("ctms.master.customer_individual", [], bank=bank), "business_date": "2026-10-04"}
        register(self.db, self.root, extra, BANKS)
        self.assertEqual(admit_next(self.db, self.root, events, retention_seconds=14, **capacity),
                         {"state": "hold", "reason": "bank_has_work_outside_history_plan"})

    def test_backfill_holds_partial_month_and_excludes_concurrent_registration(self):
        bank = "B10"
        events = self.history_plan(bank, ["2026-09-05", "2026-09-20"])
        configure_limit(self.db, "global", 100)
        configure_limit(self.db, bank, 10)
        capacity = dict(backlog=0, drain_per_second=1, retention_seconds=3600, reserve_seconds=10)
        register(self.db, self.root, events[0], BANKS)
        self.assertEqual(admit_next(self.db, self.root, events, **capacity),
                         {"state": "hold", "month": "2026-09", "reason": "partial_month"})

        # While a coordinator holds the bank's exclusive registration lock, gateway registration waits.
        coordinator, gateway = self.operator_connection(), self.operator_connection()
        gateway.execute("SET lock_timeout='200ms'")
        with coordinator.transaction():
            coordinator.execute("SELECT pg_advisory_xact_lock(hashtext('ctms.bank_registration'),hashtext(%s))",
                                (bank,))
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                register(gateway, self.root, events[1], BANKS)
            other = {**self.stage("ctms.master.account", [], bank="B11"), "business_date": "2026-09-05"}
            register(gateway, self.root, other, BANKS)
        register(gateway, self.root, events[1], BANKS)
        self.assertEqual(admit_next(self.db, self.root, events, **capacity),
                         {"state": "hold", "month": "2026-09", "reason": "awaiting_clean_reconciliation"})

    def split_transaction_event(self):
        lines = (self.root / "transactions.jsonl").read_bytes().splitlines(keepends=True)
        chunks = []
        for i, line in enumerate(lines):
            uri = f"split-{i}.jsonl"
            (self.root / uri).write_bytes(line)
            chunks.append(dict(uri=uri, expected_rows=1, checksum_sha256=sha256(line).hexdigest()))
        manifest = json.dumps({"chunks": chunks}).encode()
        (self.root / "split.manifest").write_bytes(manifest)
        return {**self.event, "manifest_uri": "split.manifest", "checksum_sha256": sha256(manifest).hexdigest()}

    def test_consumer_run_import_and_window_evidence(self):
        report = json.loads((self.root / "consumer-report.json").read_text())
        feed, = report["feeds"]
        start, end = window_time(report["window_start"]), window_time(report["window_end"])
        day = date.fromisoformat(feed["business_date"])
        schedule_day(self.db, day, end)
        event = self.split_transaction_event()
        producer = new_producer()
        for version in (1, 2, 3):
            sid = register(self.db, self.root, {**event, "submission_version": version,
                           "event_id": f"e{version}", "submission_id": f"s{version}"}, BANKS)
            self.assertTrue(process(self.db, self.root, sid, producer, BANKS))
            # Replay the historical fixture clock. Version 3 starts at the next window boundary.
            first = start if version < 3 else end
            self.db.execute("UPDATE submissions SET delivery_started_at=%s,delivery_finished_at=%s WHERE id=%s",
                            (first, first + timedelta(seconds=1), sid))

        result, = import_report(self.db, report)
        self.assertEqual((result["status"], result["acknowledged"], result["distinct_produced_keys"],
                          result["latest_covered_version"]), ("matched", 4, 1, 2))
        daily = next(r for r in daily_report(self.db, day) if r["submission_id"] == "s3")
        self.assertEqual((daily["version"], daily["last_report_version"], daily["last_report_status"]),
                         (3, 2, "matched"))
        wrong = {**feed, "distinct_landed_keys": 2, "invalid_date_rows": 1, "quarantined_rows": 1}
        with self.assertRaisesRegex(ValueError, "conflicting content"):
            import_report(self.db, {**report, "feeds": [wrong]})
        mismatch, = import_report(self.db, {**report, "run_id": "bad-counts", "feeds": [wrong]})
        self.assertEqual(mismatch["status"], "mismatch")
        self.assertCountEqual(mismatch["discrepancies"],
                              ["distinct_landed_keys", "invalid_date_rows", "quarantined_rows"])

        self.db.execute("UPDATE submissions SET delivery_finished_at=%s WHERE id='s2'", (end,))
        uncertain, = import_report(self.db, {**report, "run_id": "boundary"})
        self.assertEqual((uncertain["status"], uncertain["uncertain_submissions"]), ("insufficient_evidence", 1))
        self.assertEqual(import_report(self.db, report), [result])
        with self.assertRaisesRegex(ValueError, "duplicate"):
            import_report(self.db, {**report, "run_id": "duplicate", "feeds": [feed, feed]})
        self.assertEqual(self.db.execute("SELECT count(*) FROM consumer_runs").fetchone()[0], 3)

    def test_consumer_counts_for_rejected_empty_and_absent_feeds(self):
        template = json.loads((self.root / "consumer-report.json").read_text())
        feed = template["feeds"][0]
        start = self.db.execute("SELECT clock_timestamp()").fetchone()[0]
        topic = "ctms.master.account"
        event = self.stage(topic, [{"bank_id": "B01"}, {"bank_id": "B01", "account_number": "A",
                                                        "account_open_date": "bad-date"}])
        producer = new_producer()
        sid = register(self.db, self.root, event, BANKS)
        self.assertTrue(process(self.db, self.root, sid, producer, BANKS))
        empty = {**self.stage(topic, []), "bank_id": "B02", "submission_id": "empty", "event_id": "empty"}
        self.assertTrue(process(self.db, self.root, register(self.db, self.root, empty, BANKS), producer, BANKS))
        end = self.db.execute("SELECT clock_timestamp()").fetchone()[0]
        feeds = [{**feed, "topic": topic, "bank_id": bank, "distinct_landed_keys": int(bank == "B01")}
                 for bank in ("B01", "B02", "B03")]
        report = {**template, "window_start": start.isoformat(), "window_end": end.isoformat(), "feeds": feeds}
        actual, empty, absent = import_report(self.db, report)
        self.assertEqual((actual["status"], actual["producer_quarantined_rows"],
                          actual["producer_invalid_date_rows"]), ("matched", 1, 1))
        self.assertEqual((empty["status"], absent["status"]), ("matched", "insufficient_evidence"))
        self.assertEqual(import_report(self.db, {**report, "feeds": list(reversed(feeds))}), [actual, empty, absent])

    def test_restart_from_checkpoint_and_retire_unsent_attempt(self):
        event = self.split_transaction_event()
        sid = register(self.db, self.root, event, BANKS)
        correction = json.loads((self.root / "split-1.jsonl").read_bytes())
        correction["transaction_amount"] = 777
        newer = register(self.db, self.root, self.stage("ctms.fact.transactions", [correction], version=2), BANKS)
        reader = self.open_readback()
        producer = new_producer()
        # Interrupt the normal path after the first checkpoint and before the next authorization.
        def interrupt_second(root, uri, digest, expected):
            if uri == "split-1.jsonl":
                raise OSError("staging unavailable")
            return checked_rows(root, uri, digest, expected)

        with patch("ctms_producer.pipeline.worker.checked_rows", side_effect=interrupt_second):
            with self.assertRaisesRegex(OSError, "staging unavailable"):
                process(self.db, self.root, sid, producer, BANKS)
        self.assertEqual(self.db.execute("SELECT ordinal,acknowledged FROM chunk_receipts").fetchall(), [(0, 1)])
        self.assertEqual(self.db.execute("SELECT count(*) FROM transaction_dates").fetchone()[0], 0)
        self.assertIsNone(reserve(self.db, newer))
        self.db.execute("UPDATE submissions SET reserved_until=clock_timestamp() WHERE id=%s", (sid,))
        # This sender exits just after authorization, before handing any records to Kafka.
        sender = self.operator_connection()
        claim = reserve(sender, sid)
        self.assertIsNotNone(begin_delivery(sender, claim))
        sender.close()
        self.assertIsNone(reserve(self.db, sid))
        self.assertFalse(release_unsent(self.db, sid, 0, claim.attempt, evidence="wrong ordinal"))
        already_sent = self.read_deliveries(*reader)
        key = ("ctms.fact.transactions", "B01|T-001")
        self.assertEqual([v["transaction_amount"] for v in already_sent[key]], [12500])
        self.assertTrue(release_unsent(self.db, sid, 1, claim.attempt, evidence="sender closed; offset window checked"))
        self.assertFalse(process_reserved(self.db, self.root, claim, producer, BANKS))
        reader = self.open_readback()
        self.assertTrue(process(self.db, self.root, sid, new_producer(), BANKS))
        self.assertEqual(self.db.execute("SELECT acknowledged,rejected FROM submissions WHERE id=%s",
                                         (sid,)).fetchone(), (2, 0))
        self.assertEqual(self.db.execute("SELECT count(*) FROM transaction_dates").fetchone()[0], 1)
        # Only the second chunk is emitted by the replacement worker. Then v2 may start.
        self.assertEqual([v["transaction_amount"] for v in self.read_deliveries(*reader)[key]], [12000])
        reader = self.open_readback()
        self.assertTrue(process(self.db, self.root, newer, producer, BANKS))
        self.assertFalse(release_unsent(self.db, sid, 1, claim.attempt, evidence="stale recovery"))
        self.assertFalse(process(self.db, self.root, sid, producer, BANKS))
        self.assertEqual([v["transaction_amount"] for v in self.read_deliveries(*reader)[key]], [777])
        self.assertEqual(self.db.execute("SELECT count(*) FROM chunk_recoveries").fetchone()[0], 1)

    def test_broker_ack_before_checkpoint_leaves_chunk_blocked(self):
        event = self.split_transaction_event()
        sid = register(self.db, self.root, event, BANKS)
        newer = register(self.db, self.root, {**event, "submission_version": 2, "event_id": "e2",
                                              "submission_id": "v2"}, BANKS)
        producer = new_producer()
        reader = self.open_readback()

        class InterruptedAfterFlush(BaseException):
            pass

        class InterruptSecondFlush:
            poll = producer.poll
            produce = producer.produce
            flushes = 0

            def flush(self, timeout):
                pending = producer.flush(timeout)
                self.flushes += 1
                if self.flushes == 2 and pending == 0:
                    raise InterruptedAfterFlush()
                return pending

        sender = self.operator_connection()
        with self.assertRaises(InterruptedAfterFlush):
            process(sender, self.root, sid, InterruptSecondFlush(), BANKS)
        sender.close()
        self.assertEqual(self.db.execute("SELECT state,active_chunk,acknowledged FROM submissions WHERE id=%s",
                                         (sid,)).fetchone(), ("producing", 1, 1))
        self.assertEqual(self.db.execute("SELECT ordinal FROM chunk_receipts").fetchall(), [(0,)])
        self.assertIsNone(reserve(self.db, sid))
        self.assertIsNone(reserve(self.db, newer))
        observed = self.read_deliveries(*reader)["ctms.fact.transactions", "B01|T-001"]
        self.assertEqual([v["transaction_amount"] for v in observed], [12500, 12000])

    def test_version_order_expiry_and_stale_sender(self):
        sid = self.event["submission_id"]
        topic = "ctms.fact.transactions"
        corrected_row = json.loads((self.root / "transactions.jsonl").read_text().splitlines()[-1])
        corrected_row["transaction_amount"] = 777
        correction = self.stage(topic, [corrected_row], version=2)
        second = register(self.db, self.root, correction, BANKS)
        self.assertIsNone(reserve(self.db, second))  # v1 has not arrived.
        register(self.db, self.root, self.event, BANKS)
        first = reserve(self.db)
        self.assertEqual(first.submission_id, sid)
        self.assertIsNone(reserve(self.db, sid))
        reader = self.open_readback()
        other = self.operator_connection()
        producer, replacement_producer = new_producer(), new_producer()

        def authorize_after_takeover(conn, reservation):
            if reservation == first:
                # The first worker has staged v1 rows in memory. Hold it here while
                # a separate sender finishes the expired reservation's work and v2.
                other.execute("UPDATE submissions SET reserved_until=clock_timestamp() WHERE id=%s", (sid,))
                self.assertIsNone(begin_delivery(conn, first))
                replacement = reserve(other, sid)
                self.assertNotEqual(first.attempt, replacement.attempt)
                self.assertTrue(process_reserved(other, self.root, replacement, replacement_producer, BANKS))
                self.assertTrue(process(other, self.root, second, replacement_producer, BANKS))
                self.assertFalse(process_reserved(other, self.root, replacement, replacement_producer, BANKS))
            return begin_delivery(conn, reservation)

        with patch("ctms_producer.pipeline.worker.begin_delivery", side_effect=authorize_after_takeover):
            self.assertFalse(process_reserved(self.db, self.root, first, producer, BANKS))
        self.assertFalse(process_reserved(self.db, self.root, first, producer, BANKS))
        self.assertIsNone(reserve(self.db, sid))
        self.assertEqual(producer.flush(30), 0)
        observed = self.read_deliveries(*reader)[topic, "B01|T-001"]
        self.assertEqual([row["transaction_amount"] for row in observed], [12500, 12000, 777])

    def test_feature_discovery_before_and_after_transaction_checkpoint(self):
        """A Feature stays staged until its declared Transaction checkpoint commits."""
        tx_topic, feature_topic = "ctms.fact.transactions", "ctms.fact.features"
        account_topic = "ctms.master.account"
        examples = json.loads((ROOT / "tests/fixtures/wire-examples.json").read_text())
        tx = next(e for e in examples if e["topic"] == tx_topic)
        feature = next(e for e in examples if e["topic"] == feature_topic)
        account = {"bank_id": "B02", "account_number": "A-002"}

        day = date.fromisoformat(self.event["business_date"])
        cutoff = self.db.execute("SELECT clock_timestamp() - interval '1 hour'").fetchone()[0]
        schedule_day(self.db, day, cutoff)
        tx_event = self.stage(tx_topic, [tx["value"]])
        feature_event = self.stage(feature_topic, [feature["value"]])
        feature_event["transaction_dependencies"] = [dict(submission_id=tx_event["submission_id"], version=1)]
        feature_id = register(self.db, self.root, feature_event, BANKS)
        self.assertIsNone(reserve(self.db))
        tx_id = register(self.db, self.root, tx_event, BANKS)
        tx_claim = reserve(self.db)
        self.assertEqual(tx_claim.submission_id, tx_id)
        account_id = register(self.db, self.root, self.stage(account_topic, [account], bank="B02"), BANKS)
        other = self.operator_connection()
        other_producer = new_producer()
        tx_producer = new_producer()
        reader = self.open_readback()

        def discover_and_deliver(expected_id):
            claim = reserve(other)
            self.assertIsNotNone(claim)
            self.assertEqual(claim.submission_id, expected_id)
            self.assertTrue(process_reserved(other, self.root, claim, other_producer, BANKS))

        def flush_before_checkpoint(timeout):
            self.assertEqual(tx_producer.flush(timeout), 0)
            # The broker has acknowledged the Transaction. Its database checkpoint is still open.
            self.assertEqual(other.execute("SELECT state FROM submissions WHERE id=%s", (tx_id,)).fetchone(),
                             ("producing",))
            self.assertIsNone(other.execute("SELECT stamp FROM transaction_dates").fetchone())
            self.assertIsNone(reserve(other, feature_id))
            discover_and_deliver(account_id)
            self.assertEqual(other.execute("SELECT state,acknowledged,rejected FROM submissions WHERE id=%s",
                                           (feature_id,)).fetchone(), ("pending", 0, 0))
            waiting = next(r for r in daily_report(other, day) if r["submission_id"] == feature_id)
            self.assertEqual(waiting["delivery_state"], "waiting_for_transaction")
            self.assertTrue(waiting["transaction_dependency_overdue"])
            self.assertIsNone(other.execute("SELECT reason FROM quarantine WHERE submission_id=%s",
                                            (feature_id,)).fetchone())
            self.assertEqual(other.execute("SELECT state,acknowledged,rejected FROM submissions WHERE id=%s",
                                           (account_id,)).fetchone(), ("committed", 1, 0))
            return 0

        class DelayedCheckpoint:
            poll = tx_producer.poll
            produce = tx_producer.produce
            flush = staticmethod(flush_before_checkpoint)

        self.assertTrue(process_reserved(self.db, self.root, tx_claim, DelayedCheckpoint(), BANKS))
        self.assertEqual(dict(self.read_deliveries(*reader)), {
            (tx_topic, tx["key"]): [tx["value"]], (account_topic, "B02|A-002"): [account]})

        reader = self.open_readback()
        discover_and_deliver(feature_id)
        self.assertIsNone(reserve(other, feature_id))
        self.assertEqual(other.execute("SELECT state,acknowledged,rejected FROM submissions WHERE id=%s",
                                       (feature_id,)).fetchone(), ("committed", 1, 0))
        self.assertEqual(dict(self.read_deliveries(*reader)), {(feature_topic, feature["key"]): [feature["value"]]})

    def test_feature_waits_for_all_declared_versions_before_final_validation(self):
        tx = {"bank_id": "B01", "transaction_id": "T", "transaction_date_time": "2026-11-01T12:00:00Z"}
        first = self.stage("ctms.fact.transactions", [tx])
        correction = self.stage("ctms.fact.transactions", [tx], version=2)
        rows = [{**tx, "transaction_id": "absent"}, {**tx, "transaction_date_time": "2026-11-01T13:00:00Z"}]
        feature = self.stage("ctms.fact.features", rows)
        with self.assertRaisesRegex(ValueError, "require transaction_dependencies"):
            register(self.db, self.root, feature, BANKS)
        deps = [dict(submission_id=e["submission_id"], version=e["submission_version"]) for e in (first, correction)]
        sid = register(self.db, self.root, {**feature, "transaction_dependencies": deps}, BANKS)
        self.assertEqual(register(self.db, self.root, {**feature, "transaction_dependencies": deps[::-1]}, BANKS), sid)
        with self.assertRaisesRegex(ValueError, "conflicting submission"):
            register(self.db, self.root, {**feature, "transaction_dependencies": deps[:1]}, BANKS)
        producer = new_producer()
        first_id = register(self.db, self.root, first, BANKS)
        self.assertTrue(process(self.db, self.root, first_id, producer, BANKS))
        self.assertIsNone(reserve(self.db, sid))
        correction_id = register(self.db, self.root, correction, BANKS)
        self.assertIsNone(reserve(self.db, sid))
        self.assertTrue(process(self.db, self.root, correction_id, producer, BANKS))
        self.assertTrue(process(self.db, self.root, sid, producer, BANKS))
        reasons = self.db.execute("SELECT reason FROM quarantine WHERE submission_id=%s ORDER BY line_number",
                                  (sid,)).fetchall()
        self.assertEqual(reasons, [("missing_transaction_reference",), ("transaction_date_mismatch",)])

    def test_busy_lane_and_concurrent_discovery(self):
        sid = register(self.db, self.root, self.event, BANKS)
        independent = self.stage("ctms.master.account", [])
        other = register(self.db, self.root, independent, BANKS)
        with psycopg.connect(DSN, autocommit=True) as another:
            schema = self.db.execute("SELECT current_schema()").fetchone()[0]
            another.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
            with self.db.transaction():
                self.db.execute("SELECT id FROM submissions WHERE id=%s FOR UPDATE", (sid,))
                another.execute("SET statement_timeout='3s'")
                claim = reserve(another)
                self.assertEqual(claim.submission_id, other)
                self.assertIsNone(reserve(another))
            self.assertIsNotNone(begin_delivery(another, claim))
            correction = {**independent, "submission_id": "account-v2", "event_id": "e-v2", "submission_version": 2}
            register(self.db, self.root, correction, BANKS)
        # Losing the sender session after authorization is ambiguous. Its lane stays blocked.
        self.assertIsNone(reserve(self.db, other))
        self.assertIsNone(reserve(self.db, "account-v2"))
        self.assertEqual(reserve(self.db).submission_id, sid)

    def operator_connection(self):
        conn = psycopg.connect(DSN, autocommit=True)
        self.addCleanup(conn.close)
        schema = self.db.execute("SELECT current_schema()").fetchone()[0]
        conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        conn.execute("SET statement_timeout='5s'")
        return conn

    def test_concurrent_rate_grants_share_global_and_bank_budgets(self):
        configure_limit(self.db, "global", 5)
        configure_limit(self.db, "B01", 2)
        # Freeze accrual in this disposable schema so scheduler delays cannot refill either bucket.
        self.db.execute("UPDATE delivery_rate_limits SET refilled_at=clock_timestamp()+interval '1 hour'")
        connections = [self.operator_connection(), self.operator_connection()]

        def compete(banks, count):
            barrier = Barrier(2, timeout=5)

            def request(conn, bank):
                barrier.wait()
                return take_tokens(conn, bank, count)[0]

            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(request, conn, bank) for conn, bank in zip(connections, banks)]
                return sorted(f.result() for f in futures)

        self.assertEqual(compete(["B01", "B01"], 3), [0, 2])
        # B01's denied request did not debit the global bucket.
        self.assertEqual(compete(["B02", "B03"], 2), [1, 2])
        self.assertEqual(take_tokens(self.db, "B02", 2)[0], 0)
        configure_limit(self.db, "global", 5)
        self.assertEqual(take_tokens(self.db, "B02", 1)[0], 0)
        configure_limit(self.db, "B01", 4)
        self.assertEqual(self.db.execute("SELECT tokens FROM delivery_rate_limits WHERE scope='B01'").fetchone()[0], 0)
        self.db.execute("UPDATE delivery_rate_limits SET refilled_at=clock_timestamp()-interval '10 seconds'")
        self.assertEqual(take_tokens(self.db, "B01", 10)[0], 4)
        self.assertEqual(take_tokens(self.db, "B02", 10)[0], 1)
        configure_limit(self.db, "global", None)
        self.assertEqual(take_tokens(self.db, "B02", 10)[0], 10)

    def test_worker_observes_live_limit_and_retries_a_full_producer_queue(self):
        topic = "ctms.master.account"
        sid = register(self.db, self.root, self.stage(topic, [{"bank_id": "B01"},
                       {"bank_id": "B01", "account_number": "a"}, {"bank_id": "B01", "account_number": "b"}]), BANKS)
        configure_limit(self.db, "global", 2)
        configure_limit(self.db, "B01", 1)
        self.db.execute("UPDATE delivery_rate_limits SET refilled_at=clock_timestamp()+interval '1 hour'")
        operator = self.operator_connection()
        producer = new_producer()
        deadline = time.monotonic() + 10

        class LiveProducer:
            accepted = 0
            queue_full = True
            cleared = False
            flush = producer.flush

            def produce(self, *args, **kwargs):
                if self.queue_full:
                    self.queue_full = False
                    raise BufferError()
                producer.produce(*args, **kwargs)
                self.accepted += 1

            def poll(self, timeout):
                if time.monotonic() >= deadline:
                    raise AssertionError("worker did not pick up the changed rate limit")
                if timeout and self.accepted == 1 and not self.cleared:
                    configure_limit(operator, "B01", None)
                    self.cleared = True
                return producer.poll(timeout)

        wrapped = LiveProducer()
        self.assertTrue(process(self.db, self.root, sid, wrapped, BANKS))
        self.assertTrue(wrapped.cleared)
        self.assertEqual(wrapped.accepted, 2)
        self.assertEqual(take_tokens(self.db, "B02", 1)[0], 0)
        self.assertEqual(self.db.execute("SELECT acknowledged,rejected FROM submissions WHERE id=%s",
                                         (sid,)).fetchone(), (2, 1))

    def test_checkpoint_after_a_real_kafka_producer_queue_fills(self):
        class LimitedProducer(Producer):
            full_queue_events = 0

            def produce(self, *args, **kwargs):
                try:
                    return super().produce(*args, **kwargs)
                except BufferError:
                    self.full_queue_events += 1
                    raise

        # The one-slot queue and batching delay keep the first update pending
        # when the worker tries to submit the second update in the same chunk.
        producer = LimitedProducer({"bootstrap.servers": BROKER, "enable.idempotence": True,
                                    "allow.auto.create.topics": False, "queue.buffering.max.messages": 1,
                                    "linger.ms": 3000, "message.timeout.ms": 15000})
        reader = self.open_readback()
        sid = register(self.db, self.root, self.event, BANKS)
        self.assertTrue(process(self.db, self.root, sid, producer, BANKS))
        self.assertGreater(producer.full_queue_events, 0)
        self.assertEqual(self.db.execute(
            "SELECT state,acknowledged,rejected FROM submissions WHERE id=%s", (sid,)
        ).fetchone(), ("committed", 2, 0))
        self.assertEqual(self.db.execute(
            "SELECT ordinal,acknowledged,rejected FROM chunk_receipts WHERE submission_id=%s", (sid,)
        ).fetchall(), [(0, 2, 0)])
        deliveries = self.read_deliveries(*reader)
        key = ("ctms.fact.transactions", "B01|T-001")
        self.assertEqual(set(deliveries), {key})
        self.assertEqual([row["transaction_amount"] for row in deliveries[key]], [12500, 12000])

    def schema_settings(self, **changes):
        """Isolated settings whose connections use this test's schema."""
        schema = self.db.execute("SELECT current_schema()").fetchone()[0]
        dsn = DSN + "?options=" + quote(f"-csearch_path={schema}")
        return dataclasses.replace(isolated_dev(self.root), pg_dsn=dsn, **changes)

    def test_migrations_apply_once_and_refuse_drift(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        directory = Path(tmp.name)
        (directory / "0002_probe.sql").write_text("CREATE TABLE IF NOT EXISTS migration_probe (id integer);")
        self.assertEqual(migration_status(self.db, directory)["pending"], ["0001_baseline", "0002_probe"])
        with self.assertRaisesRegex(SchemaError, "not current"):
            ensure_current(self.db, directory)
        deployed = self.schema_settings(apply_schema=False)
        with self.assertRaises(SchemaError):
            prepare(self.db, deployed, directory)
        self.assertEqual(apply_migrations(self.db, directory), ["0001_baseline", "0002_probe"])
        self.assertEqual(apply_migrations(self.db, directory), [])
        ensure_current(self.db, directory)
        prepare(self.db, deployed, directory)
        self.db.execute("SELECT count(*) FROM migration_probe")
        actor, = self.db.execute("SELECT DISTINCT applied_by FROM schema_migrations").fetchone()
        self.assertEqual(actor, self.db.execute("SELECT current_user").fetchone()[0])

        (directory / "0002_probe.sql").write_text("CREATE TABLE IF NOT EXISTS migration_probe (id bigint);")
        self.assertEqual(migration_status(self.db, directory)["changed"], ["0002_probe"])
        with self.assertRaisesRegex(SchemaError, "refusing"):
            apply_migrations(self.db, directory)
        with self.assertRaises(SchemaError):
            ensure_current(self.db, directory)
        (directory / "0002_probe.sql").write_text("CREATE TABLE IF NOT EXISTS migration_probe (id integer);")
        self.db.execute("INSERT INTO schema_migrations (version, checksum_sha256) VALUES ('0003_newer', 'x')")
        self.assertEqual(migration_status(self.db, directory)["unknown"], ["0003_newer"])
        with self.assertRaisesRegex(SchemaError, "unknown"):
            apply_migrations(self.db, directory)
        # A rolled-back release still runs on a schema migrated by a newer release.
        ensure_current(self.db, directory)
        # A failed migration leaves nothing behind.
        self.db.execute("DELETE FROM schema_migrations WHERE version='0003_newer'")
        (directory / "0003_broken.sql").write_text("CREATE TABLE half_done (id integer); SELECT no_such_function();")
        with self.assertRaises(psycopg.Error):
            apply_migrations(self.db, directory)
        self.assertIsNone(self.db.execute("SELECT to_regclass('half_done')").fetchone()[0])
        self.assertEqual(migration_status(self.db, directory)["pending"], ["0003_broken"])
        self.assertEqual(migrations(directory)[-1][0], "0003_broken")

    def test_worker_stops_between_chunks_and_another_resumes(self):
        sid = register(self.db, self.root, self.split_transaction_event(), BANKS)
        producer = new_producer()
        first = reserve(self.db, sid)
        self.assertFalse(process_reserved(self.db, self.root, first, producer, BANKS, should_stop=lambda: True))
        state, attempt, reserved, active = self.db.execute(
            "SELECT state,attempt,reserved_until,active_chunk FROM submissions WHERE id=%s", (sid,)).fetchone()
        self.assertEqual((state, attempt, reserved, active), ("pending", None, None, None))
        receipts = self.db.execute("SELECT ordinal FROM chunk_receipts WHERE submission_id=%s", (sid,)).fetchall()
        self.assertEqual(receipts, [(0,)])
        self.assertTrue(process(self.db, self.root, sid, producer, BANKS))
        self.assertEqual(self.db.execute("SELECT state,acknowledged FROM submissions WHERE id=%s",
                                         (sid,)).fetchone(), ("committed", 2))

    def test_service_loop_delivers_until_stopped_and_exports_metrics(self):
        topic = "ctms.master.account"
        ids = [register(self.db, self.root, self.stage(topic, [{"bank_id": bank, "account_number": "A1"}],
                                                       bank=bank), BANKS) for bank in ("B01", "B02")]
        before = METRICS.value("ctms_submissions_committed_total", bank="B01", topic=topic)
        stop = threading.Event()
        self.assertEqual(run_service(self.schema_settings(), stop, max_submissions=2), 2)
        states = self.db.execute("SELECT state FROM submissions WHERE id = ANY(%s)", (ids,)).fetchall()
        self.assertEqual(states, [("committed",), ("committed",)])
        self.assertEqual(METRICS.value("ctms_submissions_committed_total", bank="B01", topic=topic), before + 1)
        self.assertEqual(METRICS.value("ctms_worker_up"), 0)
        # An idle worker returns promptly once stopped.
        stop.set()
        self.assertEqual(run_service(self.schema_settings(), stop), 0)

        server = serve_metrics(0, host="127.0.0.1")
        self.addCleanup(server.shutdown)
        with urlopen(f"http://127.0.0.1:{server.server_address[1]}/metrics", timeout=5) as response:
            body = response.read().decode()
            self.assertTrue(response.headers["Content-Type"].startswith("text/plain; version=0.0.4"))
        self.assertIn(f'ctms_submissions_committed_total{{bank="B01",topic="{topic}"}}', body)

    def test_health_checks_report_each_condition_and_clear(self):
        self.assertEqual(check_health(self.db), {name: [] for name in check_health(self.db)})
        with self.assertRaisesRegex(ValueError, "unknown thresholds"):
            check_health(self.db, stall_seconds=1)
        topic = "ctms.master.account"
        ids = {bank: register(self.db, self.root, self.stage(topic, [{"bank_id": bank, "account_number": "A1"}],
                                                             bank=bank), BANKS)
               for bank in ("B01", "B02", "B03", "B04")}
        today = date.today()
        self.db.execute("UPDATE submissions SET business_date=%s", (today,))
        self.db.execute("UPDATE submissions SET registered_at=clock_timestamp()-interval '2 hours' WHERE id=%s",
                        (ids["B01"],))
        self.db.execute("UPDATE submissions SET state='producing', active_chunk=0, "
                        "delivery_started_at=clock_timestamp()-interval '1 hour' WHERE id=%s", (ids["B02"],))
        self.db.execute("UPDATE submissions SET state='parked', failure='synthetic failure' WHERE id=%s",
                        (ids["B03"],))
        self.db.execute("UPDATE submissions SET state='committed', acknowledged=97, rejected=3 WHERE id=%s",
                        (ids["B04"],))
        set_paused(self.operator_connection(), None, None, True, "health check drill")
        self.db.execute("INSERT INTO chunk_recoveries (attempt,submission_id,ordinal,evidence) "
                        "VALUES (%s,%s,0,'synthetic evidence')", (uuid.uuid4(), ids["B02"]))
        self.db.execute("INSERT INTO consumer_runs (run_id,window_start,window_end,report) VALUES "
                        "('r1',now()-interval '2 hours',now()-interval '1 hour','{}'),"
                        "('r2',now()-interval '1 hour',now(),'{}')")
        self.db.execute("INSERT INTO consumer_feed_results (run_id,bank,topic,business_date,result) "
                        "VALUES ('r1','B04',%s,%s,'{\"status\": \"matched\"}'),"
                        "('r2','B04',%s,%s,'{\"status\": \"mismatch\"}')", (topic, today, topic, today))

        found = check_health(self.db)
        self.assertEqual([(r["bank"], r["topic"], r["reason"]) for r in found["paused_scopes"]],
                         [("*", "*", "health check drill")])
        self.assertEqual([r["submission_id"] for r in found["stalled_producing"]], [ids["B02"]])
        self.assertEqual([(r["submission_id"], r["failure"]) for r in found["parked"]],
                         [(ids["B03"], "synthetic failure")])
        self.assertEqual([r["submission_id"] for r in found["aged_pending"]], [ids["B01"]])
        self.assertEqual([(r["submission_id"], float(r["rejection_rate"])) for r in found["high_rejection"]],
                         [(ids["B04"], 0.03)])
        self.assertEqual([(r["run_id"], r["status"]) for r in found["consumer_not_matched"]], [("r2", "mismatch")])
        self.assertEqual([r["submission_id"] for r in found["recent_recoveries"]], [ids["B02"]])

        # Looser thresholds clear the threshold-based checks; a later matched report clears the mismatch.
        self.db.execute("INSERT INTO consumer_runs (run_id,window_start,window_end,report) "
                        "VALUES ('r3',now(),now()+interval '1 hour','{}')")
        self.db.execute("INSERT INTO consumer_feed_results (run_id,bank,topic,business_date,result) "
                        "VALUES ('r3','B04',%s,%s,'{\"status\": \"matched\"}')", (topic, today))
        loose = check_health(self.db, stall_minutes=120, pending_minutes=180, rejection_rate=0.05)
        for name in ("stalled_producing", "aged_pending", "high_rejection", "consumer_not_matched"):
            self.assertEqual(loose[name], [], name)
        # A receipt counts as progress for a producing submission.
        self.db.execute("INSERT INTO chunk_receipts (submission_id,ordinal,attempt,acknowledged,rejected) "
                        "VALUES (%s,0,%s,1,0)", (ids["B02"], uuid.uuid4()))
        self.assertEqual(check_health(self.db)["stalled_producing"], [])
        self.assertEqual(self.db.info.transaction_status, psycopg.pq.TransactionStatus.IDLE)

    def test_pause_blocks_new_work_and_invalidates_existing_reservations(self):
        topic = "ctms.master.account"
        operator = self.operator_connection()
        self.assertTrue(set_paused(operator, "B01", topic, True, "inspect")["changed"])
        sid = register(self.db, self.root, self.stage(topic, []), BANKS)
        self.assertTrue(lane_status(self.db, "B01", topic)["paused"])
        self.assertIsNone(reserve(self.db, sid))
        self.assertFalse(set_paused(operator, "B01", topic, True)["changed"])
        set_paused(operator, "B01", topic, False)
        old = reserve(self.db, sid)
        self.assertIsNotNone(old)
        other = register(self.db, self.root, self.stage(topic, [], bank="B02"), BANKS)
        with operator.transaction():
            set_paused(operator, "B01", topic, True)
            # Discovery skips the lane while the operator still holds its lock.
            self.assertEqual(reserve(self.db).submission_id, other)
            self.assertIsNone(reserve(self.db, sid))
        self.assertIsNone(begin_delivery(self.db, old))
        self.db.execute(SCHEMA.read_text())
        self.assertTrue(lane_status(self.db, "B01", topic)["paused"])
        set_paused(operator, "B01", topic, False, "review complete")
        self.assertFalse(set_paused(operator, "B01", topic, False)["changed"])
        self.assertIsNone(begin_delivery(self.db, old))
        fresh = reserve(self.db, sid)
        self.assertNotEqual(old.attempt, fresh.attempt)
        self.assertTrue(process_reserved(self.db, self.root, fresh, new_producer(), BANKS))
        events = self.db.execute("SELECT paused,reason FROM lane_control_events ORDER BY id").fetchall()
        self.assertEqual(events, [(True, "inspect"), (False, None), (True, None), (False, "review complete")])

    def test_overlapping_pauses_cover_future_lanes_and_survive_resume(self):
        account = "ctms.master.account"
        other_topic = "ctms.master.customer_individual"
        operator = self.operator_connection()
        first = register(self.db, self.root, self.stage(account, []), BANKS)
        stale = reserve(self.db, first)
        self.assertIsNotNone(stale)
        set_paused(operator, None, None, True)
        set_paused(operator, "B01", None, True)
        set_paused(operator, None, account, True)
        set_paused(operator, "B01", account, True)
        self.assertFalse(set_paused(operator, None, account, True)["changed"])

        # All three lanes first register while the global pause is active.
        bank_only = register(self.db, self.root, self.stage(other_topic, []), BANKS)
        topic_only = register(self.db, self.root, self.stage(account, [], bank="B02"), BANKS)
        unaffected = register(self.db, self.root, self.stage(other_topic, [], bank="B02"), BANKS)
        self.assertIsNone(reserve(self.db))
        self.assertIsNone(begin_delivery(self.db, stale))
        self.db.execute(SCHEMA.read_text())
        state = set_paused(operator, "B01", account, False)
        self.assertTrue(state["paused"])
        self.assertFalse(state["scope_paused"])
        self.assertCountEqual(state["active_pauses"], [["*", "*"], ["B01", "*"], ["*", account]])
        set_paused(operator, None, None, False)
        self.assertEqual(reserve(self.db).submission_id, unaffected)
        self.assertIsNone(reserve(self.db))
        set_paused(operator, None, account, False)
        self.assertEqual(reserve(self.db).submission_id, topic_only)
        self.assertIsNone(reserve(self.db, first))
        self.assertIsNone(reserve(self.db, bank_only))
        set_paused(operator, "B01", None, False)
        self.assertIsNone(begin_delivery(self.db, stale))
        self.assertIsNotNone(reserve(self.db, bank_only))
        fresh = reserve(self.db, first)
        self.assertNotEqual(fresh.attempt, stale.attempt)
        self.assertEqual(self.db.execute("SELECT count(*) FROM lane_control_events").fetchone()[0], 8)

    def test_topic_pause_in_progress_skips_only_matching_work(self):
        topic = "ctms.master.account"
        account = register(self.db, self.root, self.stage(topic, []), BANKS)
        other = register(self.db, self.root, self.stage("ctms.master.customer_individual", []), BANKS)
        operator = self.operator_connection()
        with operator.transaction():
            set_paused(operator, None, topic, True)
            self.assertIsNone(reserve(self.db, account))
            self.assertEqual(reserve(self.db).submission_id, other)
        self.assertIsNone(reserve(self.db, account))

    def test_upgrade_preserves_preexisting_lane_pause(self):
        topic = "ctms.master.account"
        sid = register(self.db, self.root, self.stage(topic, []), BANKS)
        set_paused(self.db, "B01", topic, True)
        # Reproduce the pre-upgrade layout: only individual lane rows and their audit entries.
        self.db.execute("DELETE FROM delivery_lanes WHERE bank='*' OR topic='*'")
        self.db.execute(SCHEMA.read_text())
        self.assertIsNone(reserve(self.db, sid))
        self.assertEqual(lane_status(self.db, "B01", topic)["active_pauses"], [["B01", topic]])
        set_paused(self.db, "B01", topic, False)
        self.assertIsNotNone(reserve(self.db, sid))

    def test_pause_during_authorized_delivery_drains_only_that_submission(self):
        topic = "ctms.master.account"
        row = {"bank_id": "B01", "account_number": "test"}
        first = register(self.db, self.root, self.stage(topic, [row]), BANKS)
        second = register(self.db, self.root, self.stage(topic, [row], version=2), BANKS)
        operator = self.operator_connection()
        producer = new_producer()
        seen = []

        class PauseAtSend:
            poll = producer.poll
            flush = producer.flush

            def produce(self, *args, **kwargs):
                seen.append(set_paused(operator, "B01", topic, True))
                seen.append(set_paused(operator, None, None, True))
                producer.produce(*args, **kwargs)

        self.assertTrue(process(self.db, self.root, first, PauseAtSend(), BANKS))
        self.assertEqual([s["producing"] for s in seen], [1, 1])
        self.assertEqual(lane_status(operator, "B01", topic)["producing"], 0)
        self.assertEqual(self.db.execute("SELECT state,acknowledged FROM submissions WHERE id=%s",
                                         (first,)).fetchone(), ("committed", 1))
        self.assertFalse(process(self.db, self.root, second, producer, BANKS))
        set_paused(operator, "B01", topic, False)
        self.assertFalse(process(self.db, self.root, second, producer, BANKS))
        set_paused(operator, None, None, False)
        self.assertTrue(process(self.db, self.root, second, producer, BANKS))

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
