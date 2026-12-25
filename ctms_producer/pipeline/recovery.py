"""Release one demonstrably unsent chunk after the previous sender has been retired."""
import argparse
import json
from uuid import UUID

import psycopg



def release_unsent(conn, submission_id, ordinal, attempt, *, evidence):
    """The operator has independently retired the sender and verified zero landed records."""
    if not evidence or not evidence.strip():
        raise ValueError("supply the evidence reference for sender retirement and broker reconciliation")
    with conn.transaction():
        recovered = conn.execute("""
            UPDATE submissions s SET state='pending', failure=NULL, active_chunk=NULL,
                attempt=NULL, reserved_until=NULL
            WHERE s.id=%s AND s.active_chunk=%s AND s.attempt=%s AND s.state IN ('producing','parked')
              AND NOT EXISTS (SELECT 1 FROM chunk_receipts r WHERE r.submission_id=s.id AND r.ordinal=%s)
              AND NOT EXISTS (SELECT 1 FROM submissions newer WHERE newer.bank=s.bank AND newer.topic=s.topic
                  AND newer.version>s.version AND (newer.state<>'pending' OR newer.delivery_started_at IS NOT NULL))
            RETURNING s.id
        """, (submission_id, ordinal, attempt, ordinal)).fetchone()
        if recovered:
            conn.execute("INSERT INTO chunk_recoveries (submission_id,ordinal,attempt,evidence) VALUES (%s,%s,%s,%s)",
                         (submission_id, ordinal, attempt, evidence))
        return bool(recovered)


if __name__ == "__main__":
    from ctms_producer.config import add_environment_arguments, settings_from_args
    from .migrate import prepare

    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("submission_id")
    parser.add_argument("ordinal", type=int)
    parser.add_argument("attempt", type=UUID)
    parser.add_argument("--sender-retired", action="store_true", required=True)
    parser.add_argument("--confirmed-unsent", action="store_true", required=True)
    parser.add_argument("--evidence", required=True)
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        prepare(conn, settings)
        released = release_unsent(conn, args.submission_id, args.ordinal, args.attempt, evidence=args.evidence)
        print(json.dumps({"released": released}))
        raise SystemExit(0 if released else 1)
