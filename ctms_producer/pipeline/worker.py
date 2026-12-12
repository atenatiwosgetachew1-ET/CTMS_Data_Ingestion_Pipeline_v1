"""Deliver ordered chunks with durable acknowledgement checkpoints."""
from collections import Counter
from hashlib import sha256
import json
from time import monotonic

from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

from ctms_producer.contract.producer import Quarantine, TopicEncoder
from .claims import begin_delivery, reserve
from .limits import SendAllowance, admission_connection
from .planner import TOPICS, checked_rows


class TransactionDates:
    def __init__(self, conn):
        self.conn = conn

    def get(self, identity):
        row = self.conn.execute("SELECT stamp FROM transaction_dates WHERE bank=%s AND transaction_id=%s",
                                identity).fetchone()
        return row[0] if row else None


def process(conn, root, submission_id, producer, allowed_banks):
    reservation = reserve(conn, submission_id)
    if reservation is None:
        return False
    return process_reserved(conn, root, reservation, producer, allowed_banks)


def send_chunk(conn, producer, encoder, topic, submission_id, ordinal, rows, allowance):
    """The caller commits this evidence only after all deliveries have drained."""
    refs = TransactionDates(conn)
    key_digests = set()
    counts = Counter()
    field_issues = Counter()
    errors = []

    def delivered(error, message):
        if error:
            if not errors:
                errors.append(str(error))
        else:
            counts["ack"] += 1

    for line, raw in enumerate(rows, 1):
        try:
            msg = encoder.encode(raw, transaction_dates=refs)
        except Quarantine as exc:
            conn.execute("INSERT INTO quarantine VALUES (%s,%s,%s,%s,%s)",
                         (submission_id, ordinal, line, exc.reason, exc.field))
            counts["rejected"] += 1
            counts["invalid_dates"] += exc.reason == "invalid_date"
            continue
        field_issues.update(f"{reason}:{field}" for reason, field in msg.issues)
        counts["invalid_dates"] += any(reason == "invalid_date" for reason, _ in msg.issues)
        allowance.acquire(len(rows) - line + 1, producer, errors)
        deadline = monotonic() + 30
        while True:
            producer.poll(0)
            if errors or monotonic() >= deadline:
                raise RuntimeError("delivery error or queue timeout")
            try:
                producer.produce(topic, key=msg.key, value=msg.value, on_delivery=delivered)
                break
            except BufferError:
                producer.poll(0.1)
        counts["sent"] += 1
        key_digests.add(sha256(msg.key).digest())
        if topic == "ctms.fact.transactions":
            row = json.loads(msg.value)
            conn.execute("INSERT INTO staged_transaction_dates VALUES (%s,%s,%s) "
                         "ON CONFLICT (submission_id,transaction_id) DO UPDATE SET stamp=EXCLUDED.stamp",
                         (submission_id, row["transaction_id"], row["transaction_date_time"]))
    if key_digests:
        conn.execute("""
            INSERT INTO delivered_keys (submission_id, key_digest)
            SELECT %s, digest FROM unnest(%s::bytea[]) AS keys(digest)
            ON CONFLICT DO NOTHING
        """, (submission_id, list(key_digests)))

    pending = producer.flush(30)
    if (pending or errors or counts["sent"] != counts["ack"]
            or counts["ack"] + counts["rejected"] != len(rows)):
        raise RuntimeError("chunk delivery accounting failed")
    return counts, field_issues


def process_reserved(conn, root, reservation, producer, allowed_banks):
    if not conn.autocommit or conn.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("delivery requires an idle autocommit connection")
    with admission_connection(conn) as admission:
        return _process_reserved(conn, root, reservation, producer, allowed_banks, admission)


def _process_reserved(conn, root, reservation, producer, allowed_banks, admission):
    sid = reservation.submission_id
    while reservation is not None:
        chunk = conn.execute("""
            SELECT c.ordinal,c.uri,c.sha256,c.expected_rows FROM chunks c JOIN submissions s ON s.id=c.submission_id
            WHERE s.id=%s AND s.attempt=%s AND s.state='pending' AND s.reserved_until > clock_timestamp()
              AND c.ordinal > coalesce(
                (SELECT max(ordinal) FROM chunk_receipts WHERE submission_id=%s), -1)
            ORDER BY ordinal LIMIT 1
        """, (sid, reservation.attempt, sid)).fetchone()
        if chunk is None:
            # An explicitly empty manifest has no sender to authorize.
            return bool(conn.execute("""
                UPDATE submissions SET state='committed', attempt=NULL, reserved_until=NULL, invalid_date_rows=0,
                    delivery_started_at=statement_timestamp(), delivery_finished_at=statement_timestamp()
                WHERE id=%s AND attempt=%s AND state='pending' AND reserved_until > clock_timestamp()
                  AND (descriptor->>'expected_rows')::bigint=0
                  AND NOT EXISTS (SELECT 1 FROM chunks WHERE submission_id=%s)
                RETURNING id
            """, (sid, reservation.attempt, sid)).fetchone())

        ordinal, uri, digest, expected = chunk
        try:
            rows = checked_rows(root, uri, digest, expected)
        except ValueError as exc:
            conn.execute("""
                UPDATE submissions SET state='parked', active_chunk=%s, failure=%s, reserved_until=NULL
                WHERE id=%s AND attempt=%s AND state='pending' AND reserved_until > clock_timestamp()
            """, (ordinal, type(exc).__name__, sid, reservation.attempt))
            raise
        claim = begin_delivery(conn, reservation)
        if claim is None:
            return False
        bank, topic, day, descriptor = claim
        try:
            encoder = TopicEncoder(TOPICS[topic], bank, allowed_banks=allowed_banks, as_of=day)
            with conn.transaction():
                prior = conn.execute("""
                    SELECT acknowledged,rejected,field_issues,coalesce(invalid_date_rows,0),
                           NOT EXISTS (SELECT 1 FROM chunks WHERE submission_id=%s AND ordinal>%s)
                    FROM submissions WHERE id=%s AND state='producing' AND attempt=%s AND active_chunk=%s
                    FOR UPDATE
                """, (sid, ordinal, sid, reservation.attempt, ordinal)).fetchone()
                if prior is None:
                    raise RuntimeError("delivery ownership lost")
                counts, issues = send_chunk(conn, producer, encoder, topic, sid, ordinal, rows,
                                            SendAllowance(admission, bank))
                ack, rejected, old_issues, invalid_dates, last = prior
                ack += counts["ack"]
                rejected += counts["rejected"]
                issues.update(old_issues)
                if last and ack + rejected != descriptor["expected_rows"]:
                    raise RuntimeError("submission delivery accounting failed")
                conn.execute("""
                    INSERT INTO chunk_receipts (submission_id,ordinal,attempt,acknowledged,rejected)
                    VALUES (%s,%s,%s,%s,%s)
                """, (sid, ordinal, reservation.attempt, counts["ack"], counts["rejected"]))
                if last and topic == "ctms.fact.transactions":
                    conn.execute("""
                        INSERT INTO transaction_dates (bank,transaction_id,stamp)
                        SELECT %s,transaction_id,stamp FROM staged_transaction_dates WHERE submission_id=%s
                        ON CONFLICT (bank,transaction_id) DO UPDATE SET stamp=EXCLUDED.stamp
                    """, (bank, sid))
                    conn.execute("DELETE FROM staged_transaction_dates WHERE submission_id=%s", (sid,))
                conn.execute("""
                    UPDATE submissions SET state=%s, acknowledged=%s, rejected=%s, field_issues=%s,
                        invalid_date_rows=%s, active_chunk=NULL, attempt=NULL,
                        delivery_finished_at=CASE WHEN %s THEN clock_timestamp() END
                    WHERE id=%s
                """, ("committed" if last else "pending", ack, rejected, Jsonb(dict(issues)),
                      invalid_dates + counts["invalid_dates"], last, sid))
        except Exception as exc:
            if not conn.closed and not conn.broken:
                conn.execute("UPDATE submissions SET state='parked',failure=%s "
                             "WHERE id=%s AND attempt=%s AND state='producing'",
                             (type(exc).__name__, sid, reservation.attempt))
            raise
        if last:
            return True
        reservation = reserve(conn, sid)
    return False
