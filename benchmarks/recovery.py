"""Run each side of the checkpoint recovery drill on an isolated worker node."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
import os
from pathlib import Path
import subprocess
import sys
from time import monotonic, sleep
from unittest.mock import patch
from uuid import UUID, uuid4

from confluent_kafka import Consumer, TopicPartition
import psycopg
from psycopg import sql

from ctms_producer.pipeline.claims import reserve
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.planner import ROOT, checked_rows, register
from ctms_producer.pipeline.worker import process_reserved


TOPIC = "ctms.fact.transactions"
LOSS_EXIT = 75


def compose(*args):
    subprocess.run(["docker", "compose", "-f", str(ROOT / "compose.yaml"), *args],
                   cwd=ROOT, check=True, timeout=150, stdout=sys.stderr)


def stage(root, sid, amounts=(12500, 12000)):
    root.mkdir()
    chunks = []
    for ordinal, amount in enumerate(amounts):
        row = dict(bank_id="B01", transaction_id=sid, transaction_amount=amount,
                   transaction_date_time="2026-11-01T14:22:05Z")
        payload = json.dumps(row).encode() + b"\n"
        name = f"{ordinal}.jsonl"
        (root / name).write_bytes(payload)
        chunks.append(dict(uri=name, checksum_sha256=sha256(payload).hexdigest(), expected_rows=1))
    manifest = json.dumps({"chunks": chunks}).encode()
    (root / "manifest.json").write_bytes(manifest)
    return dict(bank_id="B01", category="transactions", business_date="2026-11-01", event_id=sid,
                submission_id=sid, submission_version=1, manifest_uri="manifest.json",
                expected_rows=len(amounts), checksum_sha256=sha256(manifest).hexdigest())


def register_with_correction(conn, root, sid):
    register(conn, root, stage(root, sid), BANKS)
    correction = stage(root / "correction", sid, amounts=(777,))
    return register(conn, root, {**correction, "event_id": sid + "-v2", "submission_id": sid + "-v2",
                                "submission_version": 2, "manifest_uri": "correction/manifest.json"}, BANKS)


def consumer(broker):
    return Consumer({"bootstrap.servers": broker, "group.id": uuid4().hex,
                     "enable.auto.commit": False, "allow.auto.create.topics": False})


def snapshot_offsets(root, broker):
    with closing(consumer(broker)) as reader:
        topic = reader.list_topics(TOPIC, timeout=10).topics[TOPIC]
        if topic.error or not topic.partitions:
            raise RuntimeError(f"cannot inspect drill topic: {topic.error}")
        offsets = {pid: reader.get_watermark_offsets(TopicPartition(TOPIC, pid), timeout=10)[1]
                   for pid in topic.partitions}
    (root / "offsets.json").write_text(json.dumps(offsets))


def node_a(conn, root, sid, broker):
    event = stage(root, sid)
    snapshot_offsets(root, broker)
    register(conn, root, event, BANKS)
    conn.execute("CREATE TABLE drill_loss (lost_at timestamptz NOT NULL, attempt uuid NOT NULL)")

    def lose_worker(staging, uri, digest, count):
        rows = checked_rows(staging, uri, digest, count)
        if uri == "1.jsonl":
            conn.execute("INSERT INTO drill_loss SELECT clock_timestamp(), attempt FROM submissions WHERE id=%s",
                         (sid,))
            os._exit(LOSS_EXIT)
        return rows

    with patch("ctms_producer.pipeline.worker.checked_rows", side_effect=lose_worker):
        process_reserved(conn, root, reserve(conn), new_producer(broker), BANKS)
    raise RuntimeError("node A did not reach the planned interruption")


def readback(root, sid, broker, expected_amounts=(12500, 12000)):
    starts = json.loads((root / "offsets.json").read_text())
    records = []
    key = f"B01|{sid}".encode()
    with closing(consumer(broker)) as reader:
        for pid, start in starts.items():
            partition = TopicPartition(TOPIC, int(pid), start)
            low, end = reader.get_watermark_offsets(partition, timeout=10)
            if not low <= start <= end:
                raise RuntimeError("recorded drill offset is outside the current broker window")
            if start == end:
                continue
            reader.assign([partition])
            deadline = monotonic() + 30
            while start < end:
                if monotonic() >= deadline:
                    raise RuntimeError("Kafka readback timed out")
                message = reader.poll(1)
                if message is None:
                    continue
                if message.error():
                    raise RuntimeError(str(message.error()))
                if message.offset() < end and message.key() == key:
                    records.append((message.partition(), json.loads(message.value())["transaction_amount"]))
                start = message.offset() + 1
    if tuple(amount for _, amount in records) != expected_amounts or len({pid for pid, _ in records}) != 1:
        raise RuntimeError(f"unexpected Kafka records for the drill key: {records}")
    return records


def node_b(conn, root, sid, broker):
    before = conn.execute("SELECT ordinal,attempt,acknowledged FROM chunk_receipts WHERE submission_id=%s",
                          (sid,)).fetchall()
    if len(before) != 1 or before[0][0] != 0 or before[0][2] != 1:
        raise RuntimeError(f"expected only ordinal 0 to be committed: {before}")
    lost_at, lost_attempt = conn.execute("SELECT lost_at,attempt FROM drill_loss").fetchone()
    deadline = monotonic() + 90
    while (claim := reserve(conn)) is None:
        if monotonic() >= deadline:
            raise RuntimeError("replacement could not reserve the pending submission")
        sleep(0.25)
    if claim.submission_id != sid or claim.attempt == lost_attempt:
        raise RuntimeError("replacement did not receive a fresh attempt for the staged submission")
    if not process_reserved(conn, root, claim, new_producer(broker), BANKS):
        raise RuntimeError("replacement failed to finish delivery")
    receipts = conn.execute("SELECT ordinal,attempt,acknowledged FROM chunk_receipts WHERE submission_id=%s "
                            "ORDER BY ordinal", (sid,)).fetchall()
    if receipts != [before[0], (1, claim.attempt, 1)]:
        raise RuntimeError(f"unexpected receipt sequence: {receipts}")
    state, ack, rejected, finished = conn.execute(
        "SELECT state,acknowledged,rejected,delivery_finished_at FROM submissions WHERE id=%s", (sid,)).fetchone()
    if (state, ack, rejected) != ("committed", 2, 0):
        raise RuntimeError("submission accounting failed")
    records = readback(root, sid, broker)
    return dict(run_id=sid, replacement_ordinal=1, acknowledged=ack, kafka_amounts=[v for _, v in records],
                partition=records[0][0], recovery_seconds=(finished - lost_at).total_seconds())


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.add_argument("role", choices=("node-a", "node-b"))
    parser.add_argument("staging", type=Path)
    parser.add_argument("run_id", type=UUID)
    args = parser.parse_args()
    sid = args.run_id.hex
    root = args.staging / sid
    schema = sql.Identifier("recovery_" + sid)
    broker = os.environ.get("CTMS_DRILL_BROKER", BROKER)
    with psycopg.connect(os.environ.get("CTMS_DRILL_DSN", DSN), autocommit=True) as conn:
        if args.role == "node-a":
            conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        conn.execute(sql.SQL("SET search_path TO {}").format(schema))
        if args.role == "node-a":
            conn.execute(SCHEMA.read_text())
            node_a(conn, root, sid, broker)
        else:
            result = node_b(conn, root, sid, broker)
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
            print(json.dumps(result, indent=2))
