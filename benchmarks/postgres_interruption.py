"""Stop isolated PostgreSQL after a Kafka acknowledgement and before its chunk receipt."""
import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from time import monotonic
from unittest.mock import patch
from uuid import uuid4

import psycopg
from psycopg import sql

from benchmarks.recovery import compose, readback, register_with_correction, snapshot_offsets
from ctms_producer.pipeline import worker
from ctms_producer.pipeline.claims import reserve
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer


RECEIPTS = "SELECT ordinal,attempt,acknowledged FROM chunk_receipts WHERE submission_id=%s ORDER BY ordinal"


def drill(root, sid):
    schema = sql.Identifier("postgres_drill_" + sid)
    use_schema = sql.SQL("SET search_path TO {}").format(schema)
    send_chunk = worker.send_chunk
    interrupted_attempt = None
    first_receipts = None
    stopped = False

    def stop_after_ack(conn, producer, encoder, topic, submission_id, ordinal, rows, allowance):
        nonlocal interrupted_attempt, first_receipts, stopped
        counts, issues = send_chunk(conn, producer, encoder, topic, submission_id, ordinal, rows, allowance)
        if ordinal == 1:
            if counts["ack"] != 1:
                raise RuntimeError("second chunk must be acknowledged before interrupting PostgreSQL")
            first_receipts = conn.execute(RECEIPTS, (sid,)).fetchall()
            if len(first_receipts) != 1 or first_receipts[0][0] != 0 or first_receipts[0][2] != 1:
                raise RuntimeError(f"unexpected receipts before interruption: {first_receipts}")
            interrupted_attempt, = conn.execute("SELECT attempt FROM submissions WHERE id=%s", (sid,)).fetchone()
            compose("stop", "--timeout", "10", "postgres")
            stopped = True
        return counts, issues

    try:
        try:
            with psycopg.connect(DSN, autocommit=True) as conn:
                conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
                conn.execute(use_schema)
                conn.execute(SCHEMA.read_text())
                newer = register_with_correction(conn, root, sid)
                snapshot_offsets(root, BROKER)
                with patch.object(worker, "send_chunk", side_effect=stop_after_ack):
                    worker.process(conn, root, sid, new_producer(), BANKS)
        except psycopg.Error:
            if not stopped:
                raise
        else:
            raise RuntimeError("expected the worker checkpoint to fail on its interrupted connection")
        readback(root, sid, BROKER)
    finally:
        # Restore the service even if its stop command or the outage checks failed.
        if interrupted_attempt is not None:
            restart = monotonic()
            compose("up", "-d", "--no-recreate", "--no-deps", "--wait", "--wait-timeout", "120", "postgres")

    with psycopg.connect(DSN, autocommit=True) as recovered:
        recovered.execute(use_schema)
        ready_seconds = monotonic() - restart
        state, active, attempt, ack, rejected = recovered.execute(
            "SELECT state,active_chunk,attempt,acknowledged,rejected FROM submissions WHERE id=%s",
            (sid,)).fetchone()
        if (state, active, attempt, ack, rejected) != ("producing", 1, interrupted_attempt, 1, 0):
            raise RuntimeError(f"unexpected recovered ownership or counts: {state}, chunk {active}, {ack}/{rejected}")
        if recovered.execute(RECEIPTS, (sid,)).fetchall() != first_receipts:
            raise RuntimeError("durable receipts changed across the failed checkpoint")
        if reserve(recovered, sid) or reserve(recovered, newer) or reserve(recovered):
            raise RuntimeError("work became eligible despite the unresolved delivery")
        correction = recovered.execute("SELECT state,attempt,delivery_started_at FROM submissions WHERE id=%s",
                                       (newer,)).fetchone()
        if correction != ("pending", None, None):
            raise RuntimeError(f"unexpected correction state: {correction}")
        records = readback(root, sid, BROKER)
        recovered.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
    return dict(run_id=sid, recovered_state=state, unresolved_ordinal=active, checkpointed_rows=ack,
                correction_state=correction[0], kafka_amounts=[value for _, value in records],
                partition=records[0][0], postgres_restart_to_connection_seconds=ready_seconds)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.parse_args()
    sid = uuid4().hex
    with TemporaryDirectory() as tmp:
        print(json.dumps(drill(Path(tmp) / sid, sid), indent=2))
