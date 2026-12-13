"""Exercise pre-send lease expiry with two skewed Python worker clocks."""
import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

import psycopg
from psycopg import sql

from benchmarks.recovery import readback, register_with_correction, snapshot_offsets
from ctms_producer.pipeline.claims import begin_delivery, reserve
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.worker import process, process_reserved


def drill(owner, peer, root, sid):
    from time_machine import travel

    newer = register_with_correction(owner, root, sid)
    snapshot_offsets(root, BROKER)
    original_producer, replacement_producer = new_producer(), new_producer()
    skew = timedelta(minutes=10)
    lease = timedelta(seconds=5)
    before, = owner.execute("SELECT clock_timestamp()").fetchone()
    with travel(-skew):
        old = reserve(owner, sid, seconds=int(lease.total_seconds()))
    if old is None:
        raise RuntimeError("slow worker could not reserve the original submission")
    expires, now = owner.execute(
        "SELECT reserved_until, clock_timestamp() FROM submissions WHERE id=%s", (sid,)).fetchone()
    if not before + lease <= expires <= now + lease:
        raise RuntimeError("reservation expiry was outside the PostgreSQL clock bounds")

    with travel(skew):
        if datetime.now(timezone.utc) <= expires:
            raise RuntimeError("fast worker clock did not pass the lease deadline")
        if reserve(peer) is not None:
            raise RuntimeError("fast worker claimed work before database expiry")
    now, = owner.execute("SELECT clock_timestamp()").fetchone()
    if now >= expires:
        raise RuntimeError("early claim check missed the live lease")
    owner.execute("SELECT pg_sleep_until(%s)", (expires,))

    with travel(-skew):
        if datetime.now(timezone.utc) >= expires:
            raise RuntimeError("slow worker clock did not precede the expired deadline")
        if begin_delivery(owner, old) is not None:
            raise RuntimeError("expired owner authorized a send before takeover")
    with travel(skew):
        fresh = reserve(peer)
    if fresh is None or fresh.submission_id != sid or fresh.attempt == old.attempt:
        raise RuntimeError("replacement failed to claim the original with a fresh token")
    with travel(-skew):
        if process_reserved(owner, root, old, original_producer, BANKS):
            raise RuntimeError("stale owner completed after replacement")
    with travel(skew):
        if not process_reserved(peer, root, fresh, replacement_producer, BANKS):
            raise RuntimeError("replacement could not finish its valid reservation")
        if not process(peer, root, newer, replacement_producer, BANKS):
            raise RuntimeError("replacement could not deliver the correction")

    receipts = owner.execute("SELECT submission_id,ordinal,attempt,acknowledged,rejected "
                             "FROM chunk_receipts ORDER BY submission_id,ordinal").fetchall()
    counts = [(sub, ordinal, ack, rejected) for sub, ordinal, _, ack, rejected in receipts]
    if counts != [(sid, 0, 1, 0), (sid, 1, 1, 0), (newer, 0, 1, 0)]:
        raise RuntimeError(f"unexpected checkpoint counts: {counts}")
    if receipts[0][2] != fresh.attempt or any(attempt == old.attempt for _, _, attempt, _, _ in receipts):
        raise RuntimeError("checkpoint ownership did not match the takeover")
    states = owner.execute("SELECT id,state,acknowledged,rejected FROM submissions ORDER BY version").fetchall()
    if states != [(sid, "committed", 2, 0), (newer, "committed", 1, 0)]:
        raise RuntimeError(f"unexpected final submission states: {states}")
    records = readback(root, sid, BROKER, expected_amounts=(12500, 12000, 777))
    return dict(run_id=sid, slow_worker_skew_seconds=-skew.total_seconds(), fast_worker_skew_seconds=skew.total_seconds(),
                database_lease_seconds=int(lease.total_seconds()), verified_chunk_receipts=len(receipts),
                acknowledged=sum(row[3] for row in receipts), partition=records[0][0],
                kafka_amounts=[amount for _, amount in records])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.parse_args()
    sid = uuid4().hex
    schema = sql.Identifier("clock_skew_" + sid)
    with TemporaryDirectory() as tmp, psycopg.connect(DSN, autocommit=True) as owner, \
            psycopg.connect(DSN, autocommit=True) as peer:
        owner.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            for conn in (owner, peer):
                conn.execute(sql.SQL("SET search_path TO {}").format(schema))
            owner.execute(SCHEMA.read_text())
            result = drill(owner, peer, Path(tmp) / sid, sid)
        finally:
            owner.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
        print(json.dumps(result, indent=2))
