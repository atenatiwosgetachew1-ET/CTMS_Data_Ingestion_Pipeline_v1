"""Replay an ET-v1 worksheet scenario against the disposable development stack."""
import argparse
from concurrent.futures import ProcessPoolExecutor
from contextlib import closing
import csv
from datetime import date
from hashlib import sha256
import json
from multiprocessing import get_context
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import UUID, uuid4

from confluent_kafka import TopicPartition
import orjson
import psycopg
from psycopg import sql

from benchmarks.consumer_interruption import group_reader
from benchmarks.phase4 import deliver
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA
from ctms_producer.pipeline.planner import ROOT, TOPICS, register
from ctms_producer.pipeline.reconciliation import import_report

# 50 divides even the smallest cohort (B03 corporate: 50 already acknowledged).
DIVISOR = 50
COHORTS = ("acknowledged_unlanded_rows", "pending_producer_rows", "new_rows")
TEXT_FIELDS = {"account": "acct_name", "customer_individual": "full_name",
               "customer_corporate": "commercial_name", "transactions": "transaction_description",
               "features": "description_memo", "related_parties": "roles_description"}


def read_profile(scenario="catch-up"):
    with (ROOT / "docs/workload-profiles.csv").open(newline="") as file:
        rows = [r for r in csv.DictReader(file) if r["scenario"] == scenario]
    feeds = {(r["bank"], r["topic"]): r for r in rows}
    if len(rows) != len(feeds) or set(feeds) != {(b, t) for b in BANKS[:3] for t in TOPICS}:
        raise ValueError(f"expected three banks and six topics in the ET-v1 {scenario} profile")
    if scenario != "catch-up" and any(int(row[field]) != 0 for row in rows for field in COHORTS[:2]):
        raise ValueError(f"{scenario} requires zero starting backlog")
    return feeds


def stage_feed(root, run_id, bank, topic, profile, version, expected, cohort=None):
    count, remainder = divmod(int(profile[cohort or COHORTS[version - 1]]), DIVISOR)
    if remainder or count <= 0:
        raise ValueError(f"expected a positive, exactly scalable count for {bank}/{topic}/v{version}")
    day = date.fromisoformat(profile["producer_available_from"][:10]).isoformat()
    category = topic.split(".")[-1]
    sid = f"{bank}-{category}-v{version}"
    key_fields = TOPICS[topic]["key"]
    text_field = TEXT_FIELDS[category]
    chunks = []
    for start in range(0, count, 512):
        lines = []
        for index in range(start, min(start + 512, count)):
            identity = f"{run_id}-{version}-{index}"
            row = {name: identity for name in key_fields}
            row["bank_id"] = bank
            if category in ("transactions", "features"):
                row["transaction_date_time"] = day + "T17:00:00+03:00"
            row[text_field] = ""
            padding = int(profile["mean_value_bytes"]) - len(orjson.dumps(row))
            if padding < 1:
                raise ValueError("profile value size too small for required fields")
            row[text_field] = "x" * padding
            lines.append(orjson.dumps(row, option=orjson.OPT_SORT_KEYS))
            key = "|".join(row[name] for name in key_fields)
            expected[topic, key] = sha256(lines[-1]).digest()
        payload = b"\n".join(lines) + b"\n"
        name = f"{sid}-{start}.ndjson"
        (root / name).write_bytes(payload)
        chunks.append(dict(uri=name, checksum_sha256=sha256(payload).hexdigest(), expected_rows=len(lines)))
    manifest = orjson.dumps({"chunks": chunks})
    (root / f"{sid}.json").write_bytes(manifest)
    event = dict(bank_id=bank, category=category, business_date=day, submission_id=sid, event_id=sid,
                 submission_version=version, expected_rows=count, checksum_sha256=sha256(manifest).hexdigest(),
                 manifest_uri=f"{sid}.json")
    if category == "features":
        event["transaction_dependencies"] = [dict(submission_id=f"{bank}-transactions-v{version}", version=version)]
    return event


def high_offsets(reader, partitions):
    return {(tp.topic, tp.partition): reader.get_watermark_offsets(tp, timeout=10)[1] for tp in partitions}


def checkpoint(reader, offsets):
    requested = [TopicPartition(t, p, n) for (t, p), n in offsets.items()]
    saved = reader.commit(offsets=requested, asynchronous=False)
    if any(tp.error for tp in saved):
        raise RuntimeError("consumer checkpoint commit failed")
    stored = reader.committed(requested, timeout=10)
    if any(tp.error for tp in stored) or {(tp.topic, tp.partition): tp.offset for tp in stored} != offsets:
        raise RuntimeError("stored group offsets differ from the landed window")


def land_window(conn, reader, starts, ends, expected):
    positions = starts.copy()
    deadline = monotonic() + 150
    with conn.cursor() as cur, cur.copy("COPY landed (topic,wire_key,bank,value) FROM STDIN") as sink:
        while positions != ends:
            if monotonic() >= deadline:
                raise RuntimeError("consumer timed out before reaching the closed window")
            for msg in reader.consume(512, timeout=1):
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                part = msg.topic(), msg.partition()
                if msg.offset() != positions[part] or msg.offset() >= ends[part]:
                    raise RuntimeError(f"unexpected offset on {part}: {msg.offset()}")
                key = msg.key().decode()
                value = orjson.loads(msg.value())
                digest = sha256(orjson.dumps(value, option=orjson.OPT_SORT_KEYS)).digest()
                if expected.pop((msg.topic(), key), None) != digest:
                    raise RuntimeError("duplicate, unexpected or altered Kafka record")
                sink.write_row((msg.topic(), key, value["bank_id"], msg.value().decode()))
                positions[part] += 1
    if expected:
        raise RuntimeError("staged records missing from the landed window")
    checkpoint(reader, ends)


def send_cohort(pool, schema, root, events, bank_groups, *, dsn=DSN, broker=BROKER):
    # Each batch keeps transaction submissions ahead of their dependent features.
    tasks = []
    for banks in bank_groups:
        submissions = [event["submission_id"] for event in events if event["bank_id"] in banks]
        tasks.append(pool.submit(deliver, schema, root, submissions, dsn=dsn, broker=broker))
    intervals = [task.result() for task in tasks]
    if len(intervals) == 1:
        return None
    overlap = min(end for _, end, _ in intervals) - max(start for start, _, _ in intervals)
    if overlap <= 0:
        raise RuntimeError("ET-v1 worker deliveries did not overlap")
    return overlap


def drill(conn, root, run_id, workers=1, fixture_id=None, scenario="catch-up", *, dsn=DSN, broker=BROKER):
    if workers not in (1, 2):
        raise ValueError("expected one or two ET-v1 workers")
    fixture_id = fixture_id or run_id
    bank_groups = [BANKS[:3]] if workers == 1 else [BANKS[:1], BANKS[1:3]]
    schema, = conn.execute("SELECT current_schema()").fetchone()
    profile = read_profile(scenario)
    expected = {}
    fields = COHORTS if scenario == "catch-up" else ("new_rows",)
    # Catalog order puts each transaction submission before its dependent features.
    cohorts = [[stage_feed(root, fixture_id, bank, topic, profile[bank, topic], version, expected, field)
                for bank in BANKS[:3] for topic in TOPICS] for version, field in enumerate(fields, 1)]
    totals = [sum(e["expected_rows"] for e in events) for events in cohorts]
    conn.execute("CREATE TEMP TABLE landed (topic text, wire_key text, bank text, value jsonb, PRIMARY KEY(topic,wire_key))")
    recovery_overlap = []
    with closing(group_reader(run_id, broker)) as reader:
        partitions = []
        for topic in TOPICS:
            metadata = reader.list_topics(topic, timeout=10).topics[topic]
            if metadata.error or not metadata.partitions:
                raise RuntimeError(f"cannot inspect {topic}: {metadata.error}")
            partitions.extend(TopicPartition(topic, p) for p in metadata.partitions)
        starts = high_offsets(reader, partitions)
        reader.assign([TopicPartition(t, p, n) for (t, p), n in starts.items()])
        checkpoint(reader, starts)
        window_start, = conn.execute("SELECT clock_timestamp()").fetchone()
        with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
            send_start = monotonic()
            for version, events in enumerate(cohorts, 1):
                for event in events:
                    register(conn, root, event, BANKS)
                if version == 2:
                    pending, = conn.execute("SELECT sum((descriptor->>'expected_rows')::int) FROM submissions "
                                            "WHERE state='pending' AND version=2 AND acknowledged=0").fetchone()
                    middle = high_offsets(reader, partitions)
                    if pending != totals[1] or sum(middle.values()) - sum(starts.values()) != totals[0]:
                        raise RuntimeError("recovery boundary differs from the worksheet")
                    send_start = monotonic()
                overlap = send_cohort(pool, schema, root, events, bank_groups, dsn=dsn, broker=broker)
                if version >= 2 and overlap is not None:
                    recovery_overlap.append(overlap)
            send_seconds = monotonic() - send_start
        ends = high_offsets(reader, partitions)
        if sum(ends.values()) - sum(starts.values()) != sum(totals):
            raise RuntimeError("Kafka offset window differs from total scenario demand")
        drain_start = monotonic()
        land_window(conn, reader, starts, ends, expected)
        drain_seconds = monotonic() - drain_start
    window_end, = conn.execute("SELECT clock_timestamp()").fetchone()

    receipts, = conn.execute("SELECT count(*) FROM chunks JOIN chunk_receipts USING(submission_id, ordinal) "
                             "WHERE chunks.expected_rows=chunk_receipts.acknowledged AND chunk_receipts.rejected=0").fetchone()
    if receipts != sum((e["expected_rows"] + 511) // 512 for events in cohorts for e in events):
        raise RuntimeError("incomplete chunk receipts")
    counts = {(bank, topic): n for bank, topic, n in
              conn.execute("SELECT bank,topic,count(*) FROM landed GROUP BY bank,topic")}
    feeds = [dict(bank_id=b, topic=t, business_date=p["producer_available_from"][:10],
                  distinct_landed_keys=counts[b, t], quarantined_rows=0, invalid_date_rows=0)
             for (b, t), p in profile.items()]
    matched = import_report(conn, dict(run_id=run_id, window_start=window_start.isoformat(),
                                      window_end=window_end.isoformat(), feeds=feeds))
    if len(matched) != len(profile):
        raise RuntimeError("missing feed reconciliation results")
    for feed in matched:
        identity = feed["bank_id"], feed["topic"]
        demand = sum(int(profile[identity][field]) for field in COHORTS) // DIVISOR
        if (feed["status"], feed["covered_submissions"], feed["acknowledged"], counts[identity]) != (
                "matched", len(cohorts), demand, demand):
            raise RuntimeError(f"unreconciled feed: {identity}")
    result = dict(run_id=run_id, fixture_id=fixture_id, scenario=f"ET-v1 {scenario}", scale_divisor=DIVISOR,
                  workers=workers, bank_groups=bank_groups, new_rows=totals[-1], landed_rows=sum(counts.values()),
                  verified_chunk_receipts=receipts, matched_feeds=len(matched), final_lag=0,
                  synthetic_drain_seconds=drain_seconds)
    if scenario == "catch-up":
        result.update(already_acknowledged=totals[0], pending_before_recovery=totals[1],
                      recovery_cohort_overlap_seconds=recovery_overlap, recovery_acknowledgements=sum(totals[1:]),
                      recovery_send_seconds=send_seconds, recovery_rows_per_second=sum(totals[1:]) / send_seconds)
    else:
        result.update(already_acknowledged=0, pending_before_recovery=0, send_acknowledgements=totals[0],
                      registration_and_send_seconds=send_seconds,
                      registration_and_send_rows_per_second=totals[0] / send_seconds)
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.add_argument("--workers", type=int, choices=(1, 2), default=1)
    parser.add_argument("--scenario", choices=("catch-up", "normal-day", "peak-burst"), default="catch-up")
    parser.add_argument("--fixture-id", type=UUID, help="reuse a previous trial's synthetic keys and payloads")
    args = parser.parse_args()
    run_id = uuid4().hex
    schema = sql.Identifier("et_catchup_" + run_id)
    dsn = os.environ.get("CTMS_DRILL_DSN", DSN)
    broker = os.environ.get("CTMS_DRILL_BROKER", BROKER)
    with TemporaryDirectory() as tmp, psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            conn.execute(sql.SQL("SET search_path TO {}").format(schema))
            conn.execute(SCHEMA.read_text())
            result = drill(conn, Path(tmp), run_id, args.workers, args.fixture_id.hex if args.fixture_id else run_id,
                           args.scenario, dsn=dsn, broker=broker)
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
        print(json.dumps(result, indent=2))
