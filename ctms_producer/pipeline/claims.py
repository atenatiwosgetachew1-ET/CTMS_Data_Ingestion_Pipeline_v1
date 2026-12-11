"""Reserve the next eligible submission using PostgreSQL time and row locks."""
from dataclasses import dataclass
from uuid import UUID, uuid4
from psycopg.pq import TransactionStatus


@dataclass(frozen=True)
class Reservation:
    submission_id: str
    attempt: UUID


def ensure_lane(conn, bank, topic):
    conn.execute("INSERT INTO delivery_lanes (bank,topic) VALUES (%s,%s) ON CONFLICT DO NOTHING",
                 (bank, topic))


def reserve(conn, submission_id=None, *, seconds=60):
    """Omit submission_id to let any worker discover ready work across all banks."""
    if not conn.autocommit or type(seconds) is not int or seconds < 1:
        raise ValueError("reservations require autocommit and a positive duration")
    attempt = uuid4()
    row = conn.execute("""
        WITH candidate AS (
            SELECT s.id FROM submissions s JOIN delivery_lanes lane USING (bank,topic)
            WHERE (%(id)s::text IS NULL OR s.id=%(id)s)
              AND s.state='pending' AND NOT lane.paused
              AND (s.reserved_until IS NULL OR s.reserved_until <= clock_timestamp())
              AND (s.version=1 OR EXISTS (
                  SELECT 1 FROM submissions prior
                  WHERE prior.bank=s.bank AND prior.topic=s.topic
                    AND prior.version=s.version-1 AND prior.state='committed'))
            ORDER BY s.business_date, s.id
            LIMIT 1 FOR UPDATE OF lane,s SKIP LOCKED
        )
        UPDATE submissions s SET attempt=%(token)s,
            reserved_until=clock_timestamp() + %(seconds)s * interval '1 second'
        FROM candidate WHERE s.id=candidate.id RETURNING s.id
        """, {"id": submission_id, "token": attempt, "seconds": seconds}).fetchone()
    return Reservation(row[0], attempt) if row else None


def begin_delivery(conn, reservation):
    """Irreversible hand-off to a sender. Expiry alone cannot retire that sender."""
    if not conn.autocommit or conn.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("delivery ownership must commit before sending")
    return conn.execute("""
        UPDATE submissions s SET state='producing', reserved_until=NULL,
            delivery_started_at=coalesce(delivery_started_at, clock_timestamp()),
            active_chunk=(SELECT min(c.ordinal) FROM chunks c
                          LEFT JOIN chunk_receipts r USING (submission_id,ordinal)
                          WHERE c.submission_id=s.id AND r.attempt IS NULL)
        WHERE id=%s AND attempt=%s AND state='pending' AND reserved_until > clock_timestamp()
        RETURNING bank,topic,business_date,descriptor
        """, (reservation.submission_id, reservation.attempt)).fetchone()
