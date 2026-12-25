"""Admit one coordinated month at a time for an exclusive synthetic backfill bank."""
import argparse
from collections import defaultdict
from datetime import date
import json
from pathlib import Path

import psycopg

from .demo import BANKS
from .planner import CATEGORIES, register


def plan_months(events, *, registry=BANKS):
    if not isinstance(events, list) or not events:
        raise ValueError("provide the complete ordered event list for one synthetic bank")
    bank = events[0]["bank_id"]
    versions = defaultdict(int)
    months = defaultdict(list)
    ids = set()
    previous = date.min
    for event in events:
        day = date.fromisoformat(event["business_date"])
        category = event["category"]
        versions[category] += 1
        if (bank not in registry or event["bank_id"] != bank or category not in CATEGORIES
                or day < previous or event["submission_id"] in ids
                or type(event["submission_version"]) is not int or event["submission_version"] != versions[category]
                or type(event["expected_rows"]) is not int or event["expected_rows"] < 0):
            raise ValueError("backfill needs unique, chronological submissions with consecutive lane versions")
        previous = day
        ids.add(event["submission_id"])
        months[day.strftime("%Y-%m")].append(event)
    return bank, months


def admit_next(conn, root, events, *, backlog, drain_per_second, retention_seconds, reserve_seconds,
               registry=BANKS):
    """Use current synthetic observations. Each invocation admits at most one complete month."""
    bank, months = plan_months(events, registry=registry)
    if any(type(n) is not int or n < 0 for n in (backlog, drain_per_second, retention_seconds, reserve_seconds)):
        raise ValueError("capacity observations require nonnegative integers")
    with conn.transaction():
        # Serialize coordinators with the normal gateway's inserts for this admission decision.
        conn.execute("SELECT pg_advisory_xact_lock(hashtext('ctms.bank_registration'),hashtext(%s))", (bank,))
        rows = conn.execute("""
            SELECT s.id, s.state, s.rejected, s.invalid_date_rows,
                   (SELECT f.result->>'status' FROM consumer_feed_results f JOIN consumer_runs r USING(run_id)
                    WHERE (f.bank,f.topic,f.business_date)=(s.bank,s.topic,s.business_date)
                      AND r.window_start<=s.delivery_started_at AND r.window_end>s.delivery_finished_at
                      AND (f.result->>'latest_covered_version')::bigint >= s.version
                    ORDER BY r.window_end DESC,r.imported_at DESC,r.run_id DESC LIMIT 1)
            FROM submissions s WHERE s.bank=%s
        """, (bank,)).fetchall()
        existing = {sid: (state, rejects, invalid, status) for sid, state, rejects, invalid, status in rows}
        planned = {e["submission_id"]: e for e in events}
        if existing.keys() - planned.keys():
            return {"state": "hold", "reason": "bank_has_work_outside_history_plan"}
        # Check the immutable staged descriptors again on retry, before trusting a matching ID.
        for sid in existing:
            register(conn, root, planned[sid], registry)
        for month, cohort in months.items():
            present = [existing[e["submission_id"]] for e in cohort if e["submission_id"] in existing]
            if present:
                if len(present) != len(cohort):
                    return {"state": "hold", "month": month, "reason": "partial_month"}
                if any(state != "committed" or rejects != 0 or invalid != 0 or status != "matched"
                       for state, rejects, invalid, status in present):
                    return {"state": "hold", "month": month, "reason": "awaiting_clean_reconciliation"}
                continue
            if any(e["business_date"][:7] > month for sid, e in planned.items() if sid in existing):
                return {"state": "hold", "month": month, "reason": "later_month_already_registered"}
            limits = dict(conn.execute("""
                SELECT scope,messages_per_second FROM delivery_rate_limits
                WHERE scope IN ('global',%s) ORDER BY scope FOR SHARE
            """, (bank,)).fetchall())
            rate = limits.get(bank, 0)
            if not 0 < rate < limits.get("global", 0) or not drain_per_second:
                return {"state": "hold", "month": month, "reason": "missing_live_reserve_or_drain"}
            count = sum(e["expected_rows"] for e in cohort)
            # Conservatively allow the entire send and drain to run sequentially.
            seconds = (count + rate - 1) // rate + (backlog + count + drain_per_second - 1) // drain_per_second
            if seconds + reserve_seconds >= retention_seconds:
                return {"state": "hold", "month": month, "reason": "retention_headroom"}
            for event in cohort:
                register(conn, root, event, registry)
            return {"state": "admitted", "month": month, "expected_rows": count}
    return {"state": "complete", "months": len(months)}


if __name__ == "__main__":
    from ctms_producer.config import add_environment_arguments, settings_from_args
    from .migrate import prepare

    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("plan", type=Path, help="ordered JSON event array beside its staged manifests")
    for option in ("backlog", "drain-per-second", "retention-seconds", "reserve-seconds"):
        parser.add_argument("--" + option, required=True, type=int)
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        prepare(conn, settings)
        try:
            result = admit_next(conn, args.plan.parent, json.loads(args.plan.read_bytes()), backlog=args.backlog,
                                drain_per_second=args.drain_per_second, retention_seconds=args.retention_seconds,
                                reserve_seconds=args.reserve_seconds, registry=settings.banks)
        except (KeyError, ValueError, OSError) as exc:
            parser.error(str(exc))
        print(json.dumps(result))
        raise SystemExit(int(result["state"] == "hold"))
