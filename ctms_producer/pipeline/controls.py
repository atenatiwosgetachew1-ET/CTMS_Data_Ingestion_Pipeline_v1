"""Inspect, pause or resume synthetic delivery globally, by bank, by topic or by bank/topic."""
import argparse
import json

import psycopg

from .demo import BANKS
from .planner import TOPICS


def scope_keys(bank, topic, registry=BANKS):
    if bank is not None and bank not in registry:
        raise ValueError("unknown synthetic bank")
    if topic is not None and topic not in TOPICS:
        raise ValueError("unknown catalog topic")
    return (bank or "*", topic or "*")


def lane_status(conn, bank, topic, *, registry=BANKS):
    bank_key, topic_key = scope_keys(bank, topic, registry)
    row = conn.execute("""
        SELECT ARRAY(SELECT ARRAY[bank,topic] FROM delivery_lanes
                     WHERE bank IN ('*',%(bank)s) AND topic IN ('*',%(topic)s) AND paused
                     ORDER BY bank,topic),
               (SELECT count(*) FROM submissions WHERE state='producing'
                AND (%(bank)s='*' OR bank=%(bank)s) AND (%(topic)s='*' OR topic=%(topic)s))
    """, {"bank": bank_key, "topic": topic_key}).fetchone()
    blockers, producing = row
    return dict(bank=bank, topic=topic, paused=bool(blockers), producing=producing,
                scope_paused=[bank_key, topic_key] in blockers, active_pauses=blockers)


def set_paused(conn, bank, topic, paused, reason=None, *, registry=BANKS):
    bank_key, topic_key = scope_keys(bank, topic, registry)
    if type(paused) is not bool:
        raise ValueError("expected a boolean pause state")
    with conn.transaction():
        conn.execute("INSERT INTO delivery_lanes (bank,topic) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                     (bank_key, topic_key))
        # Serialize operator requests even when the requested state already holds.
        prior = conn.execute("SELECT paused FROM delivery_lanes WHERE bank=%s AND topic=%s FOR UPDATE",
                             (bank_key, topic_key)).fetchone()[0]
        if prior != paused:
            conn.execute("UPDATE delivery_lanes SET paused=%s WHERE bank=%s AND topic=%s", (paused, bank_key, topic_key))
            if paused:
                # begin_delivery competes on the same submission row and checks the attempt token.
                conn.execute("""
                    WITH reserved AS (
                        SELECT id FROM submissions WHERE state='pending' AND attempt IS NOT NULL
                        AND (%(bank)s='*' OR bank=%(bank)s) AND (%(topic)s='*' OR topic=%(topic)s)
                        ORDER BY id FOR UPDATE
                    )
                    UPDATE submissions s SET attempt=NULL, reserved_until=NULL FROM reserved WHERE s.id=reserved.id
                """, {"bank": bank_key, "topic": topic_key})
            conn.execute("INSERT INTO lane_control_events (bank,topic,paused,reason) VALUES (%s,%s,%s,%s)",
                         (bank_key, topic_key, paused, reason))
        return {**lane_status(conn, bank, topic, registry=registry), "changed": prior != paused}


if __name__ == "__main__":
    from ctms_producer.config import add_environment_arguments, settings_from_args
    from .migrate import prepare

    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("action", choices=("status", "pause", "resume"))
    parser.add_argument("target", metavar="global|BANK|TOPIC")
    parser.add_argument("topic", choices=TOPICS, nargs="?", help="optional topic after a bank")
    parser.add_argument("--reason", help="optional note for the control event")
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    if args.target not in ("global", *settings.banks, *TOPICS):
        parser.error("target must be global, a configured bank or a catalog topic")
    if args.topic and args.target not in settings.banks:
        parser.error("only a bank may be followed by a topic")
    bank = args.target if args.target in settings.banks else None
    topic = args.target if args.target in TOPICS else args.topic
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        prepare(conn, settings)
        if args.action == "status":
            result = lane_status(conn, bank, topic, registry=settings.banks)
        else:
            result = set_paused(conn, bank, topic, args.action == "pause", args.reason, registry=settings.banks)
        print(json.dumps(result))
