"""Grow and drain a synthetic consumer group's backlog on the isolated stack."""
import argparse
from contextlib import closing
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4

from confluent_kafka import TopicPartition
import psycopg
from psycopg import sql

from benchmarks.consumer_interruption import create_sink, group_reader, land_next, reconcile_landed
from benchmarks.recovery import TOPIC, readback, snapshot_offsets, stage
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.planner import register
from ctms_producer.pipeline.worker import process


def sample_offsets(reader, partition, expected_checkpoint, expected_end):
    tp = TopicPartition(TOPIC, partition)
    saved, = reader.committed([tp], timeout=10)
    low, end = reader.get_watermark_offsets(tp, timeout=10)
    if saved.error or not low <= saved.offset <= end or (saved.offset, end) != (expected_checkpoint, expected_end):
        raise RuntimeError(f"unexpected group checkpoint or broker window: {saved}, {low}..{end}; "
                           f"expected checkpoint {expected_checkpoint} and end {expected_end}")
    return dict(committed_offset=saved.offset, end_offset=end, backlog=end - saved.offset)


def drill(conn, root, sid):
    create_sink(conn)
    snapshot_offsets(root, BROKER)
    starts = json.loads((root / "offsets.json").read_text())
    producer = new_producer()
    expected_amounts = []
    samples = []
    rounds = 8
    chunks_per_round = 4
    window_start, = conn.execute("SELECT clock_timestamp()").fetchone()
    with closing(group_reader(sid)) as reader:
        for version in range(1, rounds + 1):
            # Submit four one-row chunks for one key, then grant one consumer read.
            amounts = [1000 + len(expected_amounts) + i for i in range(chunks_per_round)]
            directory = root / str(version)
            event = stage(directory, sid, amounts)
            sub = f"{sid}-v{version}"
            register(conn, root, {**event, "event_id": sub, "submission_id": sub, "submission_version": version,
                                  "manifest_uri": f"{version}/manifest.json"}, BANKS)
            if not process(conn, root, sub, producer, BANKS):
                raise RuntimeError(f"worker did not commit version {version}")
            receipts = conn.execute("SELECT ordinal,acknowledged,rejected FROM chunk_receipts "
                                    "WHERE submission_id=%s ORDER BY ordinal", (sub,)).fetchall()
            if receipts != [(ordinal, 1, 0) for ordinal in range(chunks_per_round)]:
                raise RuntimeError(f"unexpected receipts for version {version}: {receipts}")
            expected_amounts.extend(amounts)
            if version == 1:
                records = readback(root, sid, BROKER, expected_amounts=tuple(amounts))
                partition = records[0][0]
                start = starts[str(partition)]
                reader.assign([TopicPartition(TOPIC, partition, start)])
            land_next(reader, conn, sid, partition, start + version - 1)
            samples.append(sample_offsets(reader, partition, start + version, start + len(expected_amounts)))

        # Remove the one-read allowance and drain the entire observed window.
        drain_started = monotonic()
        for offset in range(samples[-1]["committed_offset"], samples[-1]["end_offset"]):
            land_next(reader, conn, sid, partition, offset)
        end = start + len(expected_amounts)
        final = sample_offsets(reader, partition, end, end)
        drain_seconds = monotonic() - drain_started

    window_end, = conn.execute("SELECT clock_timestamp()").fetchone()
    readback(root, sid, BROKER, expected_amounts=tuple(expected_amounts))
    evidence = reconcile_landed(conn, sid, window_start, window_end, expected_amounts, submissions=rounds)
    return dict(run_id=sid, partition=partition, start_offset=start, slow_consumer_samples=samples,
                final=final, drain_seconds=drain_seconds, verified_chunk_receipts=rounds * chunks_per_round,
                **evidence)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.parse_args()
    sid = uuid4().hex
    schema = sql.Identifier("consumer_lag_" + sid)
    with TemporaryDirectory() as tmp, psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            conn.execute(sql.SQL("SET search_path TO {}").format(schema))
            conn.execute(SCHEMA.read_text())
            result = drill(conn, Path(tmp), sid)
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
        print(json.dumps(result, indent=2))
