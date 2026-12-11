"""Process a Phase 2 submission once. Uncertain deliveries require operator review."""
from collections import Counter
from hashlib import sha256
import json
from time import monotonic

from psycopg.types.json import Jsonb

from ctms_producer.contract.producer import Quarantine, TopicEncoder
from .claims import begin_delivery, reserve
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


def process_reserved(conn, root, reservation, producer, allowed_banks):
    submission_id = reservation.submission_id
    claim = begin_delivery(conn, reservation)
    if claim is None:
        return False
    bank, topic, day, descriptor = claim
    counts = Counter()
    field_issues = Counter()
    errors = []

    def delivered(error, message):
        if error:
            if not errors:
                errors.append(str(error))
        else:
            counts["ack"] += 1

    try:
        encoder = TopicEncoder(TOPICS[topic], bank, allowed_banks=allowed_banks, as_of=day)
        refs = TransactionDates(conn)
        with conn.transaction():
            chunks = conn.execute("SELECT ordinal,uri,sha256,expected_rows FROM chunks "
                                  "WHERE submission_id=%s ORDER BY ordinal", (submission_id,))
            for ordinal, uri, digest, expected in chunks:
                rows = checked_rows(root, uri, digest, expected)
                key_digests = set()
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
                        conn.execute("INSERT INTO transaction_dates VALUES (%s,%s,%s) "
                                     "ON CONFLICT (bank,transaction_id) DO UPDATE SET stamp=EXCLUDED.stamp",
                                     (bank, row["transaction_id"], row["transaction_date_time"]))
                if key_digests:
                    conn.execute("""
                        INSERT INTO delivered_keys (submission_id, key_digest)
                        SELECT %s, digest FROM unnest(%s::bytea[]) AS keys(digest)
                        ON CONFLICT DO NOTHING
                    """, (submission_id, list(key_digests)))
            pending = producer.flush(30)
            if (pending or errors or counts["sent"] != counts["ack"]
                    or counts["ack"] + counts["rejected"] != descriptor["expected_rows"]):
                raise RuntimeError("submission delivery accounting failed")
            finished = conn.execute("UPDATE submissions SET state='committed',acknowledged=%s,rejected=%s,field_issues=%s, "
                               "delivery_finished_at=clock_timestamp(),invalid_date_rows=%s "
                               "WHERE id=%s AND attempt=%s AND state='producing'",
                         (counts["ack"], counts["rejected"], Jsonb(dict(field_issues)), counts["invalid_dates"],
                          submission_id, reservation.attempt))
            if finished.rowcount != 1:
                raise RuntimeError("delivery ownership lost")
    except Exception as exc:
        conn.execute("UPDATE submissions SET state='parked',failure=%s WHERE id=%s AND attempt=%s AND state='producing'",
                     (type(exc).__name__, submission_id, reservation.attempt))
        raise
    return True
