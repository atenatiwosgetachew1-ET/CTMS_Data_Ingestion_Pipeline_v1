"""Measure one checkpointing worker on the disposable loopback PostgreSQL/Kafka stack."""
import argparse
from hashlib import sha256
from itertools import islice
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, process_time
from uuid import uuid4

import psycopg
from psycopg import sql

from benchmarks.phase1 import synthetic_batches
from ctms_producer.pipeline.demo import BANKS, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.limits import configure_limit
from ctms_producer.pipeline.planner import TOPICS, register
from ctms_producer.pipeline.worker import process


TRIAL_BANKS = BANKS[:4]
ROWS_PER_FEED = 1024
ROWS_PER_CHUNK = 512
GLOBAL_RATE = 15000


def stage_inputs(root):
    events = []
    feeds = islice(synthetic_batches(ROWS_PER_FEED), len(TRIAL_BANKS) * len(TOPICS))
    for bank, topic, frame, _ in feeds:
        sid = f"{bank}-{topic}"
        chunks = []
        for ordinal, batch in enumerate(frame.iter_slices(ROWS_PER_CHUNK)):
            path = root / f"{sid}-{ordinal}.ndjson"
            payload = batch.write_ndjson().encode()
            path.write_bytes(payload)
            chunks.append(dict(uri=path.name, expected_rows=batch.height, checksum_sha256=sha256(payload).hexdigest()))
        manifest = root / f"{sid}.json"
        payload = json.dumps({"chunks": chunks}).encode()
        manifest.write_bytes(payload)
        events.append(dict(event_id=f"{sid}-event", submission_id=sid, submission_version=1, bank_id=bank,
                           category=topic.split(".")[-1], business_date="2026-11-01", expected_rows=frame.height,
                           manifest_uri=manifest.name, checksum_sha256=sha256(payload).hexdigest()))
    return events


def measure(conn, root, events):
    producer = new_producer()
    started = monotonic()
    submissions = [register(conn, root, event, BANKS) for event in events]
    worker_started = monotonic()
    cpu_start = process_time()
    for sid in submissions:
        if not process(conn, root, sid, producer, BANKS):
            raise RuntimeError(f"worker could not finish {sid}")
    finished = monotonic()
    cpu_seconds = process_time() - cpu_start

    completed, acknowledged = conn.execute("""
        SELECT count(*), sum(acknowledged) FROM submissions
        WHERE state='committed' AND rejected=0 AND field_issues='{}'::jsonb
          AND acknowledged=(descriptor->>'expected_rows')::integer
    """).fetchone()
    receipts = conn.execute("""
        SELECT count(*) FROM chunks JOIN chunk_receipts USING (submission_id,ordinal)
        WHERE chunk_receipts.acknowledged=chunks.expected_rows AND chunk_receipts.rejected=0
    """).fetchone()[0]
    expected_feeds = len(TRIAL_BANKS) * len(TOPICS)
    expected_chunks = expected_feeds * ((ROWS_PER_FEED + ROWS_PER_CHUNK - 1) // ROWS_PER_CHUNK)
    if (completed, acknowledged, receipts) != (expected_feeds, expected_feeds * ROWS_PER_FEED, expected_chunks):
        raise RuntimeError(f"unexpected committed feeds, acknowledgements or receipts: {completed}, {acknowledged}, {receipts}")
    acknowledged = int(acknowledged)
    return dict(workers=1, banks=TRIAL_BANKS, topics=list(TOPICS), rows_per_feed=ROWS_PER_FEED,
                rows_per_chunk=ROWS_PER_CHUNK, global_limit_per_second=GLOBAL_RATE, bank_limit_per_second=None,
                committed_feeds=completed, verified_chunk_receipts=receipts, acknowledged=acknowledged,
                registration_seconds=worker_started - started, worker_seconds=finished - worker_started,
                worker_cpu_seconds=cpu_seconds, worker_messages_per_second=acknowledged / (finished - worker_started),
                registration_and_delivery_messages_per_second=acknowledged / (finished - started))


def run():
    with TemporaryDirectory() as tmp, psycopg.connect(DSN, autocommit=True) as conn:
        root = Path(tmp)
        events = stage_inputs(root)
        schema = sql.Identifier("phase4_" + uuid4().hex)
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            conn.execute(sql.SQL("SET search_path TO {}").format(schema))
            conn.execute(SCHEMA.read_text())
            configure_limit(conn, "global", GLOBAL_RATE)
            return measure(conn, root, events)
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.parse_args()
    print(json.dumps(run(), indent=2))
