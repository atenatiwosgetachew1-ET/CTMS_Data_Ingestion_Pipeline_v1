"""Register and process a synthetic event using only the loopback Compose stack."""
import argparse
import json
from pathlib import Path

from confluent_kafka import Producer
import psycopg

from .planner import register
from .worker import process

DSN = "postgresql://ctms:synthetic-dev-only@127.0.0.1:15432/ctms"
BROKER = "127.0.0.1:19092"
SCHEMA = Path(__file__).with_name("schema.sql")
BANKS = {"B01"}


def new_producer():
    return Producer({"bootstrap.servers": BROKER, "enable.idempotence": True, "acks": "all",
                     "partitioner": "murmur2_random", "allow.auto.create.topics": False,
                     "compression.type": "zstd", "message.timeout.ms": 15000})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.add_argument("event", type=Path)
    args = parser.parse_args()
    with psycopg.connect(DSN, autocommit=True) as conn:
        conn.execute(SCHEMA.read_text())
        sid = register(conn, args.event.parent, json.loads(args.event.read_text()), BANKS)
        process(conn, args.event.parent, sid, new_producer(), BANKS)
        state, ack, rejected = conn.execute(
            "SELECT state,acknowledged,rejected FROM submissions WHERE id=%s", (sid,)).fetchone()
        print(json.dumps(dict(submission_id=sid, state=state, acknowledged=ack, rejected=rejected)))
        if state != "committed":
            raise SystemExit(1)
