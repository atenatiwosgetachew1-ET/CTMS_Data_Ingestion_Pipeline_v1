"""Resume an interrupted synthetic consumer from its durable Kafka group checkpoint."""
import argparse
from contextlib import closing
from hashlib import sha256
import json
from multiprocessing import get_context
import os
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from confluent_kafka import Consumer, OFFSET_STORED, TopicPartition
import psycopg
from psycopg import sql

from benchmarks.recovery import LOSS_EXIT, TOPIC, readback, register_with_correction, snapshot_offsets
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.reconciliation import import_report
from ctms_producer.pipeline.worker import process


def group_reader(sid, broker=BROKER):
    return Consumer({"bootstrap.servers": broker, "group.id": "consumer-drill-" + sid,
                     "enable.auto.commit": False, "enable.auto.offset.store": False,
                     "allow.auto.create.topics": False, "auto.offset.reset": "error"})


def land_next(reader, conn, sid, partition, expected_offset):
    msg = reader.poll(30)
    if msg is None or msg.error():
        raise RuntimeError(f"consumer poll failed at offset {expected_offset}: {msg and msg.error()}")
    if (msg.topic(), msg.partition(), msg.offset()) != (TOPIC, partition, expected_offset):
        raise RuntimeError(f"unexpected position: {msg.topic()}/{msg.partition()}/{msg.offset()}")
    key = msg.key().decode()
    row = json.loads(msg.value())
    if (key != f"B01|{sid}" or row["bank_id"] != "B01" or row["transaction_id"] != sid
            or row["transaction_date_time"] != "2026-11-01T14:22:05Z"):
        raise RuntimeError("unexpected key, identity or timestamp in the isolated consumer window")
    # The sink write commits first. A duplicate offset is an error in this drill.
    conn.execute("INSERT INTO landed VALUES (%s,%s,%s,%s)",
                 (partition, msg.offset(), key, row["transaction_amount"]))
    checkpoint, = reader.commit(message=msg, asynchronous=False)
    if checkpoint.error or (checkpoint.topic, checkpoint.partition, checkpoint.offset) != (
            TOPIC, partition, expected_offset + 1):
        raise RuntimeError(f"consumer checkpoint failed: {checkpoint}")


def interrupt_after_checkpoint(schema, sid, partition, start):
    with psycopg.connect(DSN, autocommit=True) as conn, closing(group_reader(sid)) as reader:
        conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        reader.assign([TopicPartition(TOPIC, partition, start)])
        land_next(reader, conn, sid, partition, start)
        os._exit(LOSS_EXIT)


def create_sink(conn):
    conn.execute("""CREATE TABLE landed (
        partition_id integer, kafka_offset bigint, wire_key text NOT NULL, amount numeric NOT NULL,
        PRIMARY KEY (partition_id, kafka_offset))""")


def drill(conn, schema, root, sid):
    newer = register_with_correction(conn, root, sid)
    create_sink(conn)
    snapshot_offsets(root, BROKER)
    producer = new_producer()
    window_start, = conn.execute("SELECT clock_timestamp()").fetchone()
    if not process(conn, root, sid, producer, BANKS):
        raise RuntimeError("original submission failed")
    records = readback(root, sid, BROKER)
    partition = records[0][0]
    start = json.loads((root / "offsets.json").read_text())[str(partition)]

    first = get_context("spawn").Process(target=interrupt_after_checkpoint, args=(schema, sid, partition, start))
    first.start()
    try:
        first.join(90)
        if first.exitcode != LOSS_EXIT:
            raise RuntimeError(f"consumer failed to reach the planned interruption: exit {first.exitcode}")
    finally:
        if first.is_alive():
            first.kill()
            first.join()
    if conn.execute("SELECT kafka_offset,amount FROM landed").fetchall() != [(start, 12500)]:
        raise RuntimeError("first consumer did not land exactly the first update")
    if not process(conn, root, newer, producer, BANKS):
        raise RuntimeError("correction failed while the consumer was down")
    window_end, = conn.execute("SELECT clock_timestamp()").fetchone()

    tp = TopicPartition(TOPIC, partition)
    with closing(group_reader(sid)) as replacement:
        saved, = replacement.committed([tp], timeout=10)
        low, end = replacement.get_watermark_offsets(tp, timeout=10)
        if saved.error or saved.offset != start + 1 or saved.offset < low or end != start + 3:
            raise RuntimeError(f"unexpected group checkpoint or broker window: {saved}, {low}..{end}")
        replacement.assign([TopicPartition(TOPIC, partition, OFFSET_STORED)])
        for offset in range(saved.offset, end):
            land_next(replacement, conn, sid, partition, offset)
        final, = replacement.committed([tp], timeout=10)
        if final.error or final.offset != end:
            raise RuntimeError(f"replacement failed to checkpoint the closed window: {final}")

    evidence = reconcile_landed(conn, sid, window_start, window_end, [12500, 12000, 777], submissions=2)
    return dict(run_id=sid, partition=partition, start_offset=start, resumed_offset=saved.offset,
                final_offset=final.offset, backlog_at_restart=end - saved.offset, **evidence)


def reconcile_landed(conn, sid, window_start, window_end, expected_amounts, *, submissions):
    landed = conn.execute("SELECT wire_key,amount FROM landed ORDER BY kafka_offset").fetchall()
    amounts = [amount for _, amount in landed]
    if amounts != expected_amounts:
        raise RuntimeError(f"unexpected landed updates: {amounts}")
    keys = {sha256(key.encode()).digest() for key, _ in landed}
    produced = conn.execute("SELECT DISTINCT key_digest FROM delivered_keys").fetchall()
    if keys != {digest for digest, in produced}:
        raise RuntimeError("landed key identities differ from the producer evidence")
    feed = dict(bank_id="B01", topic=TOPIC, business_date="2026-11-01", distinct_landed_keys=len(keys),
                quarantined_rows=0, invalid_date_rows=0)
    report = dict(run_id=sid, window_start=window_start.isoformat(), window_end=window_end.isoformat(), feeds=[feed])
    result, = import_report(conn, report)
    if (result["status"], result["covered_submissions"], result["acknowledged"]) != (
            "matched", submissions, len(expected_amounts)):
        raise RuntimeError(f"unexpected consumer reconciliation: {result}")
    return dict(landed_amounts=[int(amount) for amount in amounts], distinct_landed_keys=len(keys),
                producer_acknowledgements=result["acknowledged"], reconciliation=result["status"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.parse_args()
    sid = uuid4().hex
    schema = "consumer_drill_" + sid
    identifier = sql.Identifier(schema)
    with TemporaryDirectory() as tmp, psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
        conn.execute(sql.SQL("SET search_path TO {}").format(identifier))
        conn.execute(SCHEMA.read_text())
        result = drill(conn, schema, Path(tmp) / sid, sid)
        conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identifier))
        print(json.dumps(result, indent=2))
