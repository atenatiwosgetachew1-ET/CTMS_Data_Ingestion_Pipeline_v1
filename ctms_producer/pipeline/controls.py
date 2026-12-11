"""Inspect, pause or resume one synthetic bank/topic on the isolated stack."""
import argparse
import json

import psycopg

from .claims import ensure_lane
from .demo import BANKS, DSN
from .planner import TOPICS


def lane_status(conn, bank, topic):
    row = conn.execute("""
        SELECT EXISTS (SELECT 1 FROM delivery_lanes WHERE bank=%s AND topic=%s AND paused),
               (SELECT count(*) FROM submissions WHERE bank=%s AND topic=%s AND state='producing')
    """, (bank, topic, bank, topic)).fetchone()
    return dict(bank=bank, topic=topic, paused=row[0], producing=row[1])


def set_paused(conn, bank, topic, paused, reason=None):
    if bank not in BANKS or topic not in TOPICS or type(paused) is not bool:
        raise ValueError("expected a synthetic bank, catalog topic and boolean pause state")
    with conn.transaction():
        ensure_lane(conn, bank, topic)
        # Serialize operator requests even when the requested state already holds.
        prior = conn.execute("SELECT paused FROM delivery_lanes WHERE bank=%s AND topic=%s FOR UPDATE",
                             (bank, topic)).fetchone()[0]
        if prior != paused:
            conn.execute("UPDATE delivery_lanes SET paused=%s WHERE bank=%s AND topic=%s", (paused, bank, topic))
            if paused:
                # begin_delivery competes on the same submission row and checks the attempt token.
                conn.execute("""
                    UPDATE submissions SET attempt=NULL, reserved_until=NULL
                    WHERE bank=%s AND topic=%s AND state='pending' AND attempt IS NOT NULL
                """, (bank, topic))
            conn.execute("INSERT INTO lane_control_events (bank,topic,paused,reason) VALUES (%s,%s,%s,%s)",
                         (bank, topic, paused, reason))
        return {**lane_status(conn, bank, topic), "changed": prior != paused}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.add_argument("action", choices=("status", "pause", "resume"))
    parser.add_argument("bank", choices=BANKS)
    parser.add_argument("topic", choices=TOPICS)
    parser.add_argument("--reason", help="optional note for the control event")
    args = parser.parse_args()
    with psycopg.connect(DSN, autocommit=True) as conn:
        if args.action == "status":
            result = lane_status(conn, args.bank, args.topic)
        else:
            result = set_paused(conn, args.bank, args.topic, args.action == "pause", args.reason)
        print(json.dumps(result))
