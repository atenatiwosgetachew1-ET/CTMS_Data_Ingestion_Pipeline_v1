"""Read-only producer health checks over the PostgreSQL control plane, for operators and dashboards.

Each check returns rows that need attention; an empty list means healthy. The command exits 1 when any
check has rows, so a scheduler or monitor can alert on it. Per-day arrival and deadline status remains
in `feeds.daily_report`.
"""
import argparse
import json

import psycopg
from psycopg.rows import dict_row


CHECKS = {
    # Operator pauses stay visible until resumed, with who paused them and why.
    "paused_scopes": """
        SELECT l.bank, l.topic, e.changed_at AS paused_at, e.database_actor, e.reason
        FROM delivery_lanes l
        LEFT JOIN LATERAL (SELECT changed_at, database_actor, reason FROM lane_control_events c
                           WHERE c.bank=l.bank AND c.topic=l.topic AND c.paused
                           ORDER BY id DESC LIMIT 1) e ON true
        WHERE l.paused ORDER BY l.bank, l.topic
    """,
    # A sender owns the submission until it commits or parks; expiry cannot retire it. No new chunk
    # receipt for the threshold suggests a lost or stuck sender that needs the recovery procedure.
    "stalled_producing": """
        SELECT s.id AS submission_id, s.bank, s.topic, s.active_chunk, s.acknowledged,
               greatest(s.delivery_started_at, max(r.finished_at)) AS last_progress_at
        FROM submissions s LEFT JOIN chunk_receipts r ON r.submission_id=s.id
        WHERE s.state='producing'
        GROUP BY s.id
        HAVING coalesce(greatest(s.delivery_started_at, max(r.finished_at)), '-infinity')
               < statement_timestamp() - %(stall_minutes)s * interval '1 minute'
        ORDER BY last_progress_at NULLS FIRST, s.id
    """,
    "parked": """
        SELECT id AS submission_id, bank, topic, business_date, version, active_chunk, failure
        FROM submissions WHERE state='parked' ORDER BY business_date, bank, topic, version
    """,
    # Pending work older than the threshold, excluding work that is legitimately waiting.
    "aged_pending": """
        SELECT s.id AS submission_id, s.bank, s.topic, s.business_date, s.version, s.registered_at,
               w.id IS NOT NULL AS waiting_for_transaction
        FROM submissions s LEFT JOIN waiting_for_transaction w ON w.id=s.id
        WHERE s.state='pending' AND s.registered_at
              < statement_timestamp() - %(pending_minutes)s * interval '1 minute'
        ORDER BY s.registered_at, s.id
    """,
    # The design guide's starting threshold for systemic rejects is 1-2% of a submission.
    "high_rejection": """
        SELECT id AS submission_id, bank, topic, business_date, version, acknowledged, rejected,
               round(rejected::numeric / (acknowledged + rejected), 4) AS rejection_rate
        FROM submissions
        WHERE state='committed' AND acknowledged + rejected > 0
          AND rejected::numeric / (acknowledged + rejected) > %(rejection_rate)s
          AND business_date >= current_date - %(lookback_days)s
        ORDER BY rejection_rate DESC, id
    """,
    # The latest consumer report for each feed must match; insufficient evidence also needs follow-up.
    "consumer_not_matched": """
        SELECT DISTINCT ON (f.bank, f.topic, f.business_date)
               f.bank, f.topic, f.business_date, f.run_id, r.window_end, f.result->>'status' AS status
        FROM consumer_feed_results f JOIN consumer_runs r USING (run_id)
        WHERE f.business_date >= current_date - %(lookback_days)s
        ORDER BY f.bank, f.topic, f.business_date, r.window_end DESC, r.imported_at DESC, f.run_id DESC
    """,
    # Every manual release of an unsent chunk is audited; recent ones deserve a second look.
    "recent_recoveries": """
        SELECT submission_id, ordinal, attempt, database_actor, recovered_at, evidence
        FROM chunk_recoveries
        WHERE recovered_at >= statement_timestamp() - %(lookback_days)s * interval '1 day'
        ORDER BY recovered_at DESC
    """,
}

DEFAULTS = dict(stall_minutes=10, pending_minutes=60, rejection_rate=0.02, lookback_days=7)


def check_health(conn, **thresholds):
    """Run every check in one read-only snapshot and return {check: [rows needing attention]}."""
    unknown = set(thresholds) - DEFAULTS.keys()
    if unknown:
        raise ValueError(f"unknown thresholds: {sorted(unknown)}")
    params = {**DEFAULTS, **thresholds}
    results = {}
    with conn.transaction(), conn.cursor(row_factory=dict_row) as cur:
        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        for name, query in CHECKS.items():
            cur.execute(query, params)
            rows = cur.fetchall()
            if name == "consumer_not_matched":
                rows = [row for row in rows if row["status"] != "matched"]
            results[name] = rows
    return results


def prometheus(results):
    """One gauge per check, for the node-exporter textfile collector or a push gateway."""
    lines = ["# HELP ctms_health_attention_rows Control-plane rows needing attention, by health check.",
             "# TYPE ctms_health_attention_rows gauge"]
    lines += [f'ctms_health_attention_rows{{check="{name}"}} {len(rows)}' for name, rows in results.items()]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    from ctms_producer.config import add_environment_arguments, settings_from_args
    from .migrate import prepare

    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    for name, default in DEFAULTS.items():
        parser.add_argument("--" + name.replace("_", "-"), type=type(default), default=default)
    parser.add_argument("--format", choices=("json", "prometheus"), default="json")
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    thresholds = {name: getattr(args, name) for name in DEFAULTS}
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        prepare(conn, settings)
        results = check_health(conn, **thresholds)
    print(prometheus(results) if args.format == "prometheus" else json.dumps(results, default=str, indent=2),
          end="" if args.format == "prometheus" else "\n")
    # The Prometheus form always exits 0 so a collector still records healthy zero values.
    raise SystemExit(0 if args.format == "prometheus" else int(any(results.values())))
