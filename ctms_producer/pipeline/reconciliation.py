"""Import a closed synthetic consumer window and audit its per-feed counts."""
import argparse
from datetime import UTC, date, datetime
import json
from pathlib import Path

import psycopg
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb

from .demo import BANKS
from .planner import TOPICS


def window_time(value):
    if not isinstance(value, str):
        raise ValueError("window bounds require an ISO timestamp")
    stamp = datetime.fromisoformat(value)
    if stamp.utcoffset() is None:
        raise ValueError("window bounds require a UTC offset")
    return stamp.astimezone(UTC)


def normalize_report(report, *, registry=BANKS):
    if not isinstance(report, dict) or not isinstance(report.get("run_id"), str) or not report["run_id"].strip():
        raise ValueError("missing consumer run ID")
    start = window_time(report.get("window_start"))
    end = window_time(report.get("window_end"))
    if start >= end or not isinstance(report.get("feeds"), list):
        raise ValueError("invalid report window or feed list")
    feeds = {}
    for feed in report["feeds"]:
        if not isinstance(feed, dict) or feed.get("bank_id") not in registry or feed.get("topic") not in tuple(TOPICS):
            raise ValueError("unknown report feed")
        if not isinstance(feed.get("business_date"), str):
            raise ValueError("missing business date")
        day = date.fromisoformat(feed["business_date"]).isoformat()
        identity = (feed["bank_id"], feed["topic"], day)
        if identity in feeds:
            raise ValueError("duplicate report feed")
        for field in ("distinct_landed_keys", "quarantined_rows", "invalid_date_rows"):
            if type(feed.get(field)) is not int or feed[field] < 0:
                raise ValueError(f"invalid count for {field}")
        feeds[identity] = {**feed, "business_date": day}
    return {**report, "window_start": start.isoformat(), "window_end": end.isoformat(),
            "feeds": [feeds[key] for key in sorted(feeds)]}


def compare_feed(conn, feed, start, end):
    # Bound actual sends by the worker's authorization and final broker flush.
    # A straddling or ambiguous attempt cannot certify a consumer window.
    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute("""
            WITH candidates AS (
                SELECT id, version, acknowledged, rejected, invalid_date_rows,
                       (state='committed' AND delivery_started_at >= %(start)s
                        AND delivery_finished_at < %(end)s AND invalid_date_rows IS NOT NULL) IS TRUE AS covered
                FROM submissions
                WHERE bank=%(bank_id)s AND topic=%(topic)s AND business_date=%(business_date)s
                  AND (state <> 'pending' OR delivery_started_at IS NOT NULL)
                  AND coalesce(delivery_started_at, registered_at, '-infinity') < %(end)s
                  AND coalesce(delivery_finished_at, 'infinity') >= %(start)s
            )
            SELECT count(*) FILTER (WHERE covered) AS covered_submissions,
                   count(*) FILTER (WHERE NOT covered) AS uncertain_submissions,
                   max(version) FILTER (WHERE covered) AS latest_covered_version,
                   coalesce(sum(acknowledged) FILTER (WHERE covered), 0)::bigint AS acknowledged,
                   coalesce(sum(rejected) FILTER (WHERE covered), 0)::bigint AS producer_quarantined_rows,
                   coalesce(sum(invalid_date_rows) FILTER (WHERE covered), 0)::bigint AS producer_invalid_date_rows,
                   (SELECT count(DISTINCT k.key_digest) FROM delivered_keys k
                    JOIN candidates c ON c.id=k.submission_id WHERE c.covered) AS distinct_produced_keys
            FROM candidates
        """, {**feed, "start": start, "end": end})
        evidence = cur.fetchone()
    discrepancies = []
    if not evidence["covered_submissions"] or evidence["uncertain_submissions"]:
        status = "insufficient_evidence"
    else:
        if evidence["distinct_produced_keys"] != feed["distinct_landed_keys"]:
            discrepancies.append("distinct_landed_keys")
        # Rejected input and unparseable dates are quarantined or omitted before sending.
        for field in ("quarantined_rows", "invalid_date_rows"):
            if feed[field]:
                discrepancies.append(field)
        status = "mismatch" if discrepancies else "matched"
    return {**feed, **evidence, "status": status, "discrepancies": discrepancies}


def import_report(conn, report, *, registry=BANKS):
    """Atomically record the first comparison. Retries return its original evidence."""
    report = normalize_report(report, registry=registry)
    run_id = report["run_id"]
    start, end = window_time(report["window_start"]), window_time(report["window_end"])
    with conn.transaction():
        if end > conn.execute("SELECT clock_timestamp()").fetchone()[0]:
            raise ValueError("consumer window has not closed")
        inserted = conn.execute("""
            INSERT INTO consumer_runs (run_id, window_start, window_end, report) VALUES (%s,%s,%s,%s)
            ON CONFLICT DO NOTHING RETURNING run_id
        """, (run_id, start, end, Jsonb(report))).fetchone()
        if inserted:
            for feed in report["feeds"]:
                result = compare_feed(conn, feed, start, end)
                conn.execute("""
                    INSERT INTO consumer_feed_results (run_id,bank,topic,business_date,result)
                    VALUES (%s,%s,%s,%s,%s)
                """, (run_id, feed["bank_id"], feed["topic"], feed["business_date"], Jsonb(result)))
        elif conn.execute("SELECT report FROM consumer_runs WHERE run_id=%s", (run_id,)).fetchone()[0] != report:
            raise ValueError("conflicting content for existing consumer run ID")
        rows = conn.execute("""
            SELECT result FROM consumer_feed_results WHERE run_id=%s ORDER BY bank,topic,business_date
        """, (run_id,)).fetchall()
    return [result for result, in rows]


if __name__ == "__main__":
    from ctms_producer.config import add_environment_arguments, settings_from_args
    from .migrate import prepare

    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("report", type=Path)
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        prepare(conn, settings)
        try:
            report = json.loads(args.report.read_bytes())
            results = import_report(conn, report, registry=settings.banks)
        except (ValueError, OSError) as exc:
            parser.error(str(exc))
        print(json.dumps({"run_id": report["run_id"], "feeds": results}, indent=2))
        raise SystemExit(int(any(row["status"] != "matched" for row in results)))
