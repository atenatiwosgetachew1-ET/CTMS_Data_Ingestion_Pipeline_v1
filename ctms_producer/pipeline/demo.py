"""Register and process a synthetic event using only the loopback Compose stack."""
import argparse
import json
from pathlib import Path

from confluent_kafka import Producer
import psycopg

from .claims import reserve
from .planner import register
from .worker import process_reserved

DSN = "postgresql://ctms:synthetic-dev-only@127.0.0.1:15432/ctms"
BROKER = "127.0.0.1:19092"
SCHEMA = Path(__file__).with_name("schema.sql")
BANKS = tuple(f"B{i:02d}" for i in range(1, 36))


def new_producer(broker=BROKER):
    return Producer({"bootstrap.servers": broker, "enable.idempotence": True, "acks": "all",
                     "partitioner": "murmur2_random", "allow.auto.create.topics": False,
                     "compression.type": "zstd", "message.timeout.ms": 15000})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    inputs = parser.add_mutually_exclusive_group(required=True)
    inputs.add_argument("event", type=Path, nargs="?")
    inputs.add_argument("--next", type=Path, metavar="STAGING_ROOT", help="process one eligible staged submission")
    args = parser.parse_args()
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(SCHEMA.read_text())
        if args.next is not None:
            root = args.next
            claim = reserve(conn)
            if claim is None:
                print(json.dumps(dict(state="idle")))
                raise SystemExit(0)
            sid = claim.submission_id
        else:
            root = args.event.parent
            sid = register(conn, root, json.loads(args.event.read_text()), BANKS)
            claim = reserve(conn, sid)
        if claim is not None:
            process_reserved(conn, root, claim, new_producer(), BANKS)
        state, ack, rejected = conn.execute(
            """SELECT CASE WHEN w.id IS NOT NULL THEN 'waiting_for_transaction' ELSE s.state END,
                      s.acknowledged,s.rejected FROM submissions s LEFT JOIN waiting_for_transaction w USING(id)
               WHERE s.id=%s""", (sid,)).fetchone()
        print(json.dumps(dict(submission_id=sid, state=state, acknowledged=ack, rejected=rejected)))
        if state not in ("committed", "waiting_for_transaction"):
            raise SystemExit(1)
