"""Review synthetic pilot and onboarding cohorts against stored daily evidence."""
import argparse
from datetime import date, timedelta
import json

import psycopg

from .demo import BANKS
from .planner import TOPICS


def review(conn, stage, banks, end_day, *, registry=BANKS):
    sizes = {"pilot": range(2, 4), "wave": range(5, 9), "fleet": [len(registry)]}
    banks = sorted(banks)
    if (stage not in sizes or len(banks) not in sizes[stage] or len(set(banks)) != len(banks)
            or not set(banks).issubset(registry)):
        raise ValueError("select a distinct cohort of 2–3 pilot banks, 5–8 wave banks or the full fleet")
    days = 7 if stage == "pilot" else 3
    first = end_day - timedelta(days=days - 1)
    # Generate the expected matrix independently so missing schedules and reports count.
    # Every version needs its own covering comparison, including earlier corrected versions.
    rows = conn.execute("""
        WITH grid AS (
            SELECT %s::date + i AS day, bank, topic
            FROM generate_series(0, %s) AS dates(i)
            CROSS JOIN unnest(%s::text[]) AS banks(bank)
            CROSS JOIN unnest(%s::text[]) AS topics(topic)
        )
        SELECT g.day, g.bank, g.topic, e.deadline IS NOT NULL AS scheduled,
               count(s.id), min(s.registered_at) <= e.deadline AS on_time,
               bool_and(s.state='committed') AS committed,
               bool_and(coalesce(s.rejected=0 AND s.invalid_date_rows=0, false)) AS clean,
               count(report.status), bool_and(report.status='matched') AS matched
        FROM grid g
        LEFT JOIN feed_expectations e ON (e.business_date,e.bank,e.topic)=(g.day,g.bank,g.topic)
        LEFT JOIN submissions s ON (s.business_date,s.bank,s.topic)=(g.day,g.bank,g.topic)
        LEFT JOIN LATERAL (
            SELECT f.result->>'status' AS status
            FROM consumer_feed_results f JOIN consumer_runs r USING (run_id)
            WHERE (f.business_date,f.bank,f.topic)=(g.day,g.bank,g.topic)
              AND r.window_start <= s.delivery_started_at AND r.window_end > s.delivery_finished_at
              AND (f.result->>'latest_covered_version')::bigint >= s.version
            ORDER BY r.window_end DESC,r.imported_at DESC,r.run_id DESC LIMIT 1
        ) report ON true
        GROUP BY g.day,g.bank,g.topic,e.deadline ORDER BY g.day,g.bank,g.topic
    """, (first, days - 1, banks, list(TOPICS))).fetchall()
    summaries = {}
    for day, bank, topic, scheduled, submitted, on_time, committed, clean, reported, matched in rows:
        daily = summaries.setdefault(day, {"day": day.isoformat(), "reviewed_feeds": 0, "issues": []})
        if submitted and reported == submitted:
            daily["reviewed_feeds"] += 1
        checks = {"unscheduled": scheduled, "late_or_unknown_arrival": on_time, "uncommitted": committed,
                  "review_rejections_or_dates": clean, "unreconciled": reported == submitted and matched}
        reasons = [reason for reason, passed in checks.items() if not passed] if submitted else ["missing_submission"]
        if reasons:
            daily["issues"].append({"bank": bank, "topic": topic, "reasons": reasons})
    daily = list(summaries.values())
    expected = len(banks) * len(TOPICS)
    ready = all(d["reviewed_feeds"] == expected for d in daily) and all(not d["issues"] for d in daily[-3:])
    return {"stage": stage, "banks": banks, "expected_feeds_per_day": expected,
            "days": daily, "ready_for_review": ready}


if __name__ == "__main__":
    from ctms_producer.config import add_environment_arguments, settings_from_args
    from .migrate import prepare

    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("stage", choices=("pilot", "wave", "fleet"))
    parser.add_argument("end_day", type=date.fromisoformat)
    parser.add_argument("banks", nargs="+")
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    with psycopg.connect(settings.pg_dsn) as conn:
        prepare(conn, settings)
        try:
            result = review(conn, args.stage, args.banks, args.end_day, registry=settings.banks)
        except ValueError as exc:
            parser.error(str(exc))
        print(json.dumps(result, indent=2))
        raise SystemExit(int(not result["ready_for_review"]))
