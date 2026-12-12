"""Interrupt the Kafka service in the isolated CTMS Compose stack during delivery."""
import argparse
import json
from multiprocessing import get_context
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic
from unittest.mock import patch
from uuid import uuid4

import psycopg
from psycopg import sql

from benchmarks.recovery import readback, snapshot_offsets, stage
from ctms_producer.pipeline.claims import reserve
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.planner import ROOT, checked_rows, register
from ctms_producer.pipeline.recovery import release_unsent
from ctms_producer.pipeline.worker import process


def compose(*args):
    subprocess.run(["docker", "compose", "-f", str(ROOT / "compose.yaml"), *args],
                   cwd=ROOT, check=True, timeout=150, stdout=sys.stderr)


def interrupted_worker(schema, root, sid):
    def stop_at_second_chunk(directory, uri, digest, count):
        rows = checked_rows(directory, uri, digest, count)
        if uri == "1.jsonl":
            compose("stop", "--timeout", "10", "kafka")
        return rows

    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(schema)))
        producer = new_producer()
        with patch("ctms_producer.pipeline.worker.checked_rows", side_effect=stop_at_second_chunk):
            try:
                process(conn, root, sid, producer, BANKS)
            except RuntimeError as exc:
                if str(exc) != "chunk delivery accounting failed" or producer.flush(0):
                    raise
            else:
                raise RuntimeError("expected delivery failure while the broker was stopped")


def drill(conn, schema, root, sid):
    event = stage(root, sid)
    register(conn, root, event, BANKS)
    correction = stage(root / "correction", sid, amounts=(777,))
    newer = register(conn, root, {**correction, "event_id": sid + "-v2", "submission_id": sid + "-v2",
                                 "submission_version": 2, "manifest_uri": "correction/manifest.json"}, BANKS)
    snapshot_offsets(root, BROKER)
    sender = get_context("spawn").Process(target=interrupted_worker, args=(schema, root, sid))
    sender.start()
    try:
        sender.join(120)
        if sender.exitcode != 0:
            raise RuntimeError(f"interrupted sender failed to finish the outage check: exit {sender.exitcode}")
        state, active, attempt, ack, rejected = conn.execute(
            "SELECT state,active_chunk,attempt,acknowledged,rejected FROM submissions WHERE id=%s", (sid,)).fetchone()
        if (state, active, ack, rejected) != ("parked", 1, 1, 0):
            raise RuntimeError(f"unexpected outage state: {state}, chunk {active}, counts {ack}/{rejected}")
        receipt_sql = ("SELECT ordinal,attempt,acknowledged FROM chunk_receipts "
                       "WHERE submission_id=%s ORDER BY ordinal")
        before = conn.execute(receipt_sql, (sid,)).fetchall()
        if len(before) != 1 or before[0][0] != 0 or before[0][2] != 1:
            raise RuntimeError(f"unexpected receipts during outage: {before}")
        if reserve(conn, sid) or reserve(conn, newer):
            raise RuntimeError("a retry or correction became eligible during the outage")
    finally:
        if sender.is_alive():
            sender.kill()
            sender.join()
        restart = monotonic()
        compose("up", "-d", "--no-recreate", "--no-deps", "--wait", "--wait-timeout", "120", "kafka")

    # The isolated sender has exited. Check the same-key offset window before releasing its attempt.
    readback(root, sid, BROKER, expected_amounts=(12500,))
    if not release_unsent(conn, sid, 1, attempt, evidence=f"drill {sid}: sender exited, only ordinal 0 landed"):
        raise RuntimeError("could not release the confirmed unsent attempt")
    if reserve(conn, newer):
        raise RuntimeError("correction became eligible before original delivery completed")
    producer = new_producer()
    if not process(conn, root, sid, producer, BANKS) or not process(conn, root, newer, producer, BANKS):
        raise RuntimeError("original submission or correction did not finish")
    delivery_seconds = monotonic() - restart
    after = conn.execute(receipt_sql, (sid,)).fetchall()
    if len(after) != 2 or after[0] != before[0] or after[1][0] != 1 or after[1][1] == attempt or after[1][2] != 1:
        raise RuntimeError(f"unexpected resumed receipts: {after}")
    totals = conn.execute("SELECT state,acknowledged,rejected FROM submissions ORDER BY version").fetchall()
    if totals != [("committed", 2, 0), ("committed", 1, 0)]:
        raise RuntimeError(f"unexpected final submission counts: {totals}")
    records = readback(root, sid, BROKER, expected_amounts=(12500, 12000, 777))
    return dict(run_id=sid, outage_state=state, outage_acknowledged=ack, resumed_ordinal=1,
                kafka_amounts=[value for _, value in records], partition=records[0][0],
                restart_to_final_commit_observed_seconds=delivery_seconds)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.parse_args()
    sid = uuid4().hex
    schema = "broker_drill_" + sid
    with TemporaryDirectory() as tmp, psycopg.connect(DSN, autocommit=True) as conn:
        identifier = sql.Identifier(schema)
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
        conn.execute(sql.SQL("SET search_path TO {}").format(identifier))
        conn.execute(SCHEMA.read_text())
        result = drill(conn, schema, Path(tmp) / sid, sid)
        conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(identifier))
        print(json.dumps(result, indent=2))
