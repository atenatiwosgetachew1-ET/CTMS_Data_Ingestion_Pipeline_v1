"""Schedule and report daily synthetic feed arrivals on the isolated development stack."""
import argparse
from datetime import date, datetime
import json

import psycopg
from psycopg.rows import dict_row

from .demo import BANKS
from .planner import TOPICS


def schedule_day(conn, day, deadline, *, registry=BANKS):
    if deadline.utcoffset() is None:
        raise ValueError("deadline requires an explicit UTC offset")
    with conn.transaction():
        conn.execute("""
            INSERT INTO feed_expectations (business_date, bank, topic, deadline)
            SELECT %s, bank, topic, %s
            FROM unnest(%s::text[]) AS banks(bank)
            CROSS JOIN unnest(%s::text[]) AS topics(topic)
            ORDER BY bank, topic
            ON CONFLICT DO NOTHING
        """, (day, deadline, list(registry), list(TOPICS)))
        conflict = conn.execute("""
            SELECT 1 FROM feed_expectations WHERE business_date=%s AND deadline<>%s LIMIT 1
        """, (day, deadline)).fetchone()
        if conflict:
            raise ValueError("day already scheduled with a different deadline")


def daily_report(conn, day):
    """Return current delivery state and first-arrival timeliness for every expected feed."""
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            WITH latest AS (
                SELECT DISTINCT ON (bank, topic) bank, topic, s.id, version, state,
                       (descriptor->>'expected_rows')::bigint AS expected_rows,
                       min(registered_at) OVER feed AS first_known_receipt,
                       bool_or(registered_at IS NULL) OVER feed AS unknown_receipt,
                       w.id IS NOT NULL AS waiting,
                       array_agg(s.id) FILTER (WHERE w.id IS NOT NULL) OVER feed AS waiting_ids
                FROM submissions s LEFT JOIN waiting_for_transaction w ON w.id=s.id
                WHERE business_date=%s
                WINDOW feed AS (PARTITION BY bank, topic)
                ORDER BY bank, topic, version DESC
            )
            SELECT e.bank, e.topic, e.business_date, e.deadline, s.id AS submission_id,
                   s.version, CASE WHEN s.waiting THEN 'waiting_for_transaction'
                                   ELSE s.state END AS delivery_state, s.expected_rows,
                   coalesce(s.waiting_ids, ARRAY[]::text[]) AS waiting_submission_ids,
                   (s.waiting_ids IS NOT NULL AND statement_timestamp() >= e.deadline) AS transaction_dependency_overdue,
                   last_report.run_id AS last_report_id, last_report.window_end AS last_report_window_end,
                   last_report.result->>'status' AS last_report_status,
                   (last_report.result->>'latest_covered_version')::bigint AS last_report_version,
                   CASE WHEN s.id IS NULL AND statement_timestamp() >= e.deadline THEN 'missing'
                        WHEN s.id IS NULL THEN 'expected'
                        WHEN s.first_known_receipt <= e.deadline THEN 'on_time'
                        WHEN s.unknown_receipt THEN 'unknown'
                        ELSE 'late' END AS arrival_status
            FROM feed_expectations e LEFT JOIN latest s USING (bank, topic)
            LEFT JOIN LATERAL (
                SELECT r.run_id, r.window_end, f.result
                FROM consumer_feed_results f JOIN consumer_runs r USING (run_id)
                WHERE f.bank=e.bank AND f.topic=e.topic AND f.business_date=e.business_date
                ORDER BY r.window_end DESC, r.imported_at DESC, r.run_id DESC LIMIT 1
            ) last_report ON true
            WHERE e.business_date=%s ORDER BY e.bank, e.topic
        """, (day, day))
        rows = cur.fetchall()
    if not rows:
        raise ValueError("no expectations scheduled for this business date")
    return rows


if __name__ == "__main__":
    from ctms_producer.config import add_environment_arguments, settings_from_args
    from .migrate import prepare

    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("day", type=date.fromisoformat, help="business date (YYYY-MM-DD)")
    parser.add_argument("--deadline", type=datetime.fromisoformat,
                        help="schedule this day's feeds with an offset-qualified arrival deadline")
    parser.add_argument("--check-overdue", action="store_true",
                        help="print feeds overdue while awaiting Transactions and exit 1 if any need attention")
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        prepare(conn, settings)
        try:
            if args.deadline is not None:
                schedule_day(conn, args.day, args.deadline, registry=settings.banks)
            rows = daily_report(conn, args.day)
        except ValueError as exc:
            parser.error(str(exc))
        if args.check_overdue:
            rows = [row for row in rows if row["transaction_dependency_overdue"]]
        print(json.dumps(rows, default=lambda value: value.isoformat(), indent=2))
        if args.check_overdue and rows:
            raise SystemExit(1)
