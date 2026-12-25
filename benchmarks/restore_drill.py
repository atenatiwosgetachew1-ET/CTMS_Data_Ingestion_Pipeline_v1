"""Restore PostgreSQL and staging from a backup taken before Kafka moved on, then reconcile and resume.

The backup captures one committed submission. A correction is delivered after the backup, then the
drill destroys the control-plane schema and the staging tree and restores both. Delivery is paused
globally before any worker can reserve work. Kafka readback is compared with the restored receipts to
count acknowledged records the backup does not describe. The gateway then re-stages and re-registers
the lost correction, delivery resumes, and Kafka must show the same version again, never an older one.
"""
import argparse
import json
from pathlib import Path
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4

import psycopg
from psycopg import sql

from benchmarks.recovery import readback, snapshot_offsets, stage
from ctms_producer.pipeline import worker
from ctms_producer.pipeline.claims import reserve
from ctms_producer.pipeline.controls import lane_status, set_paused
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.planner import ROOT, register

STATE = "SELECT id,state,acknowledged,rejected FROM submissions ORDER BY id"
RECEIPTS = "SELECT submission_id,ordinal,acknowledged FROM chunk_receipts ORDER BY submission_id,ordinal"


def postgres_tool(*args, stdin=None, stdout=None):
    """Run a PostgreSQL client inside the isolated Compose service; never against another host."""
    subprocess.run(["docker", "compose", "-f", str(ROOT / "compose.yaml"), "exec", "-T", "postgres", *args,
                    "-U", "ctms", "-d", "ctms"], cwd=ROOT, check=True, timeout=150,
                   stdin=stdin, stdout=stdout or sys.stderr)


def deliver(conn, root, sid):
    if not worker.process(conn, root, sid, new_producer(), BANKS):
        raise RuntimeError(f"worker could not finish {sid}")


def correction_event(root, sid):
    event = stage(root / "correction", sid, amounts=(777,))
    return {**event, "event_id": sid + "-v2", "submission_id": sid + "-v2", "submission_version": 2,
            "manifest_uri": "correction/manifest.json"}


def drill(work, sid):
    name = "restore_drill_" + sid
    schema = sql.Identifier(name)
    use_schema = sql.SQL("SET search_path TO {}").format(schema)
    root, backup_root, dump = work / "staging", work / "backup-staging", work / "control-plane.dump"
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        conn.execute(use_schema)
        conn.execute(SCHEMA.read_text())
        try:
            # 1. Deliver version 1 and record the Kafka start offsets inside the staging tree.
            register(conn, root, stage(root, sid), BANKS)
            snapshot_offsets(root, BROKER)
            deliver(conn, root, sid)
            backed_up_state = conn.execute(STATE).fetchall()
            backed_up_receipts = conn.execute(RECEIPTS).fetchall()

            # 2. Back up the control-plane schema and the staging tree together.
            started = monotonic()
            with dump.open("wb") as out:
                postgres_tool("pg_dump", "--format=custom", "--schema", name, stdout=out)
            shutil.copytree(root, backup_root)
            backup_seconds = monotonic() - started

            # 3. Kafka moves past the backup: the correction is staged, registered and delivered.
            register(conn, root, correction_event(root, sid), BANKS)
            deliver(conn, root, sid + "-v2")
            readback(root, sid, BROKER, expected_amounts=(12500, 12000, 777))

            # 4. Lose both the control plane and staging.
            conn.execute("RESET search_path")
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
            shutil.rmtree(root)

            # 5. Restore both, then fence delivery before anything can reserve work.
            restore_started = monotonic()
            with dump.open("rb") as source:
                postgres_tool("pg_restore", "--exit-on-error", stdin=source)
            shutil.copytree(backup_root, root)
            conn.execute(use_schema)
            fenced = set_paused(conn, None, None, True, reason="restore drill: reconcile before resuming")
            restore_seconds = monotonic() - restore_started
            if not fenced["paused"] or reserve(conn) is not None:
                raise RuntimeError("delivery was not fenced after restore")
            if conn.execute(STATE).fetchall() != backed_up_state:
                raise RuntimeError("restored submissions differ from the backup")
            if conn.execute(RECEIPTS).fetchall() != backed_up_receipts:
                raise RuntimeError("restored chunk receipts differ from the backup")

            # 6. Reconcile: Kafka holds acknowledged records the restored receipts do not describe.
            restored_acks = sum(ack for _, _, ack in backed_up_receipts)
            records = readback(root, sid, BROKER, expected_amounts=(12500, 12000, 777))
            beyond_backup = len(records) - restored_acks
            if beyond_backup != 1:
                raise RuntimeError(f"expected one record beyond the restored checkpoint, found {beyond_backup}")

            # 7. The gateway re-stages and re-registers the lost correction. It stays fenced until resume.
            register(conn, root, correction_event(root, sid), BANKS)
            if reserve(conn) is not None:
                raise RuntimeError("re-registered work became eligible while delivery was paused")
            resumed = set_paused(conn, None, None, False, reason="restore drill: Kafka reconciled")
            deliver(conn, root, sid + "-v2")
            recovered_seconds = monotonic() - restore_started
            final = readback(root, sid, BROKER, expected_amounts=(12500, 12000, 777, 777))
            states = conn.execute("SELECT id,state,acknowledged FROM submissions ORDER BY id").fetchall()
            if states != [(sid, "committed", 2), (sid + "-v2", "committed", 1)]:
                raise RuntimeError(f"unexpected final submission states: {states}")
            events = conn.execute("SELECT paused,reason FROM lane_control_events WHERE bank='*' AND topic='*' "
                                  "ORDER BY id").fetchall()
        finally:
            conn.execute("RESET search_path")
            conn.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(schema))
    return dict(run_id=sid, backup_bytes=dump.stat().st_size if dump.exists() else None,
                backup_seconds=round(backup_seconds, 3), restore_and_fence_seconds=round(restore_seconds, 3),
                restore_to_redelivered_seconds=round(recovered_seconds, 3),
                restored_submissions=len(backed_up_state), restored_receipts=len(backed_up_receipts),
                kafka_records_beyond_backup=beyond_backup, still_paused_after_reregistration=True,
                resumed_paused=resumed["paused"], control_events=[list(e) for e in events],
                kafka_amounts=[value for _, value in final], partition=final[0][0])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.parse_args()
    run = uuid4().hex
    with TemporaryDirectory() as tmp:
        print(json.dumps(drill(Path(tmp), run), indent=2))
