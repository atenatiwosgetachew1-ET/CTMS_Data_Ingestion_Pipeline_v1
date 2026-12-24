"""Attribute one checkpointing worker's wall time to delivery stages on the Phase 4 workload."""
import argparse
import cProfile
import json
from pathlib import Path
import pstats
from tempfile import TemporaryDirectory
from time import monotonic
from uuid import uuid4

import psycopg
from psycopg import sql

from benchmarks.phase4 import GLOBAL_RATE, ROWS_PER_CHUNK, ROWS_PER_FEED, TRIAL_BANKS, stage_inputs
from ctms_producer.pipeline.demo import BANKS, BROKER, DSN, SCHEMA, new_producer
from ctms_producer.pipeline.limits import configure_limit
from ctms_producer.pipeline.planner import TOPICS, register
from ctms_producer.pipeline.worker import process


def matches(func, path, name):
    filename, _, funcname = func
    return funcname == name and filename.replace("\\", "/").endswith(path)


def builtin(func, name):
    # Only confluent-kafka Producer methods; psycopg may wait on sockets through select.epoll.poll.
    return func[0] == "~" and f"'{name}' of 'cimpl.Producer'" in func[2]


def stage_seconds(stats):
    """Cumulative seconds per stage. cProfile timing is wall-clock and includes waits on I/O."""
    table = stats.stats

    def cumulative(predicate):
        return sum(ct for func, (_, _, _, ct, _) in table.items() if predicate(func))

    def own(predicate):
        return sum(tt for func, (_, _, tt, _, _) in table.items() if predicate(func))

    def called_from(callee, caller):
        total = 0.0
        for func, (_, _, _, _, callers) in table.items():
            if callee(func):
                total += sum(entry[3] for site, entry in callers.items() if caller(site))
        return total

    execute = lambda f: matches(f, "psycopg/connection.py", "execute")
    lookups = cumulative(lambda f: matches(f, "ctms_producer/pipeline/worker.py", "get"))
    stages = {
        "read_and_verify_chunk": cumulative(lambda f: matches(f, "ctms_producer/pipeline/planner.py", "checked_rows")),
        "encode_rows": cumulative(lambda f: matches(f, "ctms_producer/contract/producer.py", "encode")) - lookups,
        "feature_transaction_date_lookups": lookups,
        "per_row_sql_in_send_chunk": called_from(execute, lambda f: matches(
            f, "ctms_producer/pipeline/worker.py", "send_chunk")),
        "transaction_row_json_parse": called_from(lambda f: matches(f, "json/__init__.py", "loads"), lambda f: matches(
            f, "ctms_producer/pipeline/worker.py", "send_chunk")),
        "rate_admission": cumulative(lambda f: matches(f, "ctms_producer/pipeline/limits.py", "acquire")),
        "kafka_produce": own(lambda f: builtin(f, "produce")),
        "kafka_poll": own(lambda f: builtin(f, "poll")),
        "kafka_flush": own(lambda f: builtin(f, "flush")),
        "control_sql_reserve_claim_checkpoint": sum(
            called_from(execute, lambda f, name=name: matches(f, path, name))
            for path, name in (("ctms_producer/pipeline/worker.py", "_process_reserved"),
                               ("ctms_producer/pipeline/claims.py", "reserve"),
                               ("ctms_producer/pipeline/claims.py", "begin_delivery"))),
    }
    # Polls made while waiting for rate allowance are already inside rate_admission.
    stages["kafka_poll"] -= called_from(lambda f: builtin(f, "poll"), lambda f: matches(
        f, "ctms_producer/pipeline/limits.py", "acquire"))
    return {name: round(max(value, 0.0), 4) for name, value in stages.items()}


def top_own_time(stats, limit=8):
    rows = sorted(stats.stats.items(), key=lambda item: item[1][2], reverse=True)[:limit]
    return [dict(function=f"{Path(f[0]).name}:{f[2]}", own_seconds=round(v[2], 4), calls=v[1]) for f, v in rows]


def run():
    with TemporaryDirectory() as tmp, psycopg.connect(DSN, autocommit=True) as conn:
        root = Path(tmp)
        events = stage_inputs(root)
        schema = sql.Identifier("profile_" + uuid4().hex)
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(schema))
        try:
            conn.execute(sql.SQL("SET search_path TO {}").format(schema))
            conn.execute(SCHEMA.read_text())
            configure_limit(conn, "global", GLOBAL_RATE)
            # Keep each bank's Transaction before its Feature, as in the benchmark.
            submissions = [register(conn, root, event, BANKS) for event in events]
            producer = new_producer(BROKER)
            profiler = cProfile.Profile()
            started = monotonic()
            profiler.enable()
            for sid in submissions:
                if not process(conn, root, sid, producer, BANKS):
                    raise RuntimeError(f"worker could not finish {sid}")
            profiler.disable()
            elapsed = monotonic() - started
            acknowledged, = conn.execute("""
                SELECT sum(acknowledged) FROM submissions
                WHERE state='committed' AND rejected=0 AND acknowledged=(descriptor->>'expected_rows')::integer
            """).fetchone()
            expected = len(TRIAL_BANKS) * len(TOPICS) * ROWS_PER_FEED
            acknowledged = int(acknowledged or 0)  # PostgreSQL sum() returns a Decimal.
            if acknowledged != expected:
                raise RuntimeError(f"expected {expected} clean acknowledgements, found {acknowledged}")
        finally:
            conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(schema))
    stats = pstats.Stats(profiler)
    stages = stage_seconds(stats)
    return dict(workers=1, banks=TRIAL_BANKS, topics=list(TOPICS), rows_per_feed=ROWS_PER_FEED,
                rows_per_chunk=ROWS_PER_CHUNK, global_limit_per_second=GLOBAL_RATE, acknowledged=acknowledged,
                profiled_wall_seconds=round(elapsed, 4), profiled_rows_per_second=round(acknowledged / elapsed, 1),
                stage_seconds=stages, unattributed_seconds=round(elapsed - sum(stages.values()), 4),
                top_own_time=top_own_time(stats),
                note="cProfile adds per-call overhead, inflating Python-heavy stages relative to I/O waits.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.add_argument("--annotate", action="store_true", help="also print GitHub notice annotations")
    args = parser.parse_args()
    try:
        result = run()
    except Exception as exc:
        if args.annotate:
            print(f"::error title=Worker profile failed::{type(exc).__name__}: {str(exc)[:300]}")
        raise
    print(json.dumps(result, indent=2))
    if args.annotate:
        wall = result["profiled_wall_seconds"]
        parts = ", ".join(f"{name}={seconds:.2f}s ({100 * seconds / wall:.0f}%)"
                          for name, seconds in sorted(result["stage_seconds"].items(), key=lambda i: -i[1]))
        print(f"::notice title=Worker profile stages::{result['acknowledged']} rows in {wall:.2f}s "
              f"({result['profiled_rows_per_second']} rows/s profiled). {parts}, "
              f"unattributed={result['unattributed_seconds']:.2f}s")
        top = ", ".join(f"{row['function']}={row['own_seconds']:.2f}s/{row['calls']}" for row in result["top_own_time"])
        print(f"::notice title=Worker profile own time::{top}")
