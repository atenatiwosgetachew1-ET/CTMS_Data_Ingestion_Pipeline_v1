"""Compare checkpointing workers on the disposable loopback PostgreSQL/Kafka stack."""
import argparse
from concurrent.futures import ProcessPoolExecutor
from hashlib import sha256
from itertools import islice
import json
from multiprocessing import get_context
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic, process_time
from uuid import uuid4

import psycopg
from psycopg import sql

from benchmarks.phase1 import synthetic_batches
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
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
        event = dict(event_id=f"{sid}-event", submission_id=sid, submission_version=1, bank_id=bank,
                     category=topic.split(".")[-1], business_date="2026-11-01", expected_rows=frame.height,
                     manifest_uri=manifest.name, checksum_sha256=sha256(payload).hexdigest())
        if topic == "ctms.fact.features":
            event["transaction_dependencies"] = [dict(submission_id=f"{bank}-ctms.fact.transactions", version=1)]
        events.append(event)
    return events


def deliver(schema, root, submissions, *, dsn=DSN, broker=BROKER):
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        producer = new_producer(broker)
        started = monotonic()
        cpu_start = process_time()
        for sid in submissions:
            if not process(conn, root, sid, producer, BANKS):
                raise RuntimeError(f"worker could not finish {sid}")
        return started, monotonic(), process_time() - cpu_start


def measure(conn, schema, root, events, workers):
    # Keep each bank's Transaction and Feature submissions on the same worker in source order.
    worker_by_bank = {bank: index % workers for index, bank in enumerate(TRIAL_BANKS)}
    batches = [[] for _ in range(workers)]
    started = monotonic()
    for event in events:
        sid = register(conn, root, event, BANKS)
        batches[worker_by_bank[event["bank_id"]]].append(sid)
    registered = monotonic()
    with ProcessPoolExecutor(max_workers=workers, mp_context=get_context("spawn")) as pool:
        tasks = [pool.submit(deliver, schema, root, batch) for batch in batches]
        starts, finishes, cpu_times = zip(*(task.result() for task in tasks))
    worker_seconds = max(finishes) - min(starts)
    overlap_seconds = min(finishes) - max(starts) if workers > 1 else None
    if overlap_seconds is not None and overlap_seconds <= 0:
        raise RuntimeError("the two workers did not overlap")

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
    return dict(workers=workers, banks=TRIAL_BANKS, topics=list(TOPICS), rows_per_feed=ROWS_PER_FEED,
                rows_per_chunk=ROWS_PER_CHUNK, global_limit_per_second=GLOBAL_RATE, bank_limit_per_second=None,
                committed_feeds=completed, verified_chunk_receipts=receipts, acknowledged=acknowledged,
                feeds_per_worker=[len(batch) for batch in batches], registration_seconds=registered - started,
                worker_seconds=worker_seconds, worker_overlap_seconds=overlap_seconds,
                worker_cpu_seconds=sum(cpu_times), worker_messages_per_second=acknowledged / worker_seconds,
                registration_and_delivery_messages_per_second=acknowledged / (max(finishes) - started))


def run(workers):
    with TemporaryDirectory() as tmp, psycopg.connect(DSN, autocommit=True) as conn:
        root = Path(tmp)
        events = stage_inputs(root)
        schema = "phase4_" + uuid4().hex
        identifier = sql.Identifier(schema)
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
        try:
            conn.execute(sql.SQL("SET search_path TO {}").format(identifier))
            conn.execute(SCHEMA.read_text())
            configure_limit(conn, "global", GLOBAL_RATE)
            return measure(conn, schema, root, events, workers)
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identifier))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.add_argument("--workers", type=int, choices=(1, 2), default=1)
    args = parser.parse_args()
    print(json.dumps(run(args.workers), indent=2))
