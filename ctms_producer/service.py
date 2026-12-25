"""Long-running CTMS producer worker: discover eligible work, deliver it and checkpoint every chunk.

Run one process per worker slot. SIGTERM or SIGINT stops the loop at the next chunk boundary: the
current chunk finishes and commits its receipt, and the submission returns to `pending` for any worker
to resume. A supervisor (systemd, Docker, Kubernetes) restarts the process after a fatal error such as
a lost database connection; delivery state lives in PostgreSQL, so a restart loses nothing.
"""
import argparse
import logging
from pathlib import Path
import signal
import threading
from time import monotonic

from confluent_kafka import Producer
import psycopg

from ctms_producer.config import add_environment_arguments, isolated_dev, settings_from_args
from ctms_producer.observability import METRICS, configure_logging, event, serve_metrics
from ctms_producer.pipeline.claims import reserve
from ctms_producer.pipeline.migrate import prepare
from ctms_producer.pipeline.worker import process_reserved

IDLE_MIN, IDLE_MAX = 0.2, 5.0
FLUSH_SECONDS = 30


def run(settings, stop, *, producer=None, max_submissions=None):
    """Loop until `stop` is set or `max_submissions` claims have been processed. Returns that count."""
    if settings.staging_root is None:
        raise ValueError("the worker needs a staging root")
    processed, idle = 0, IDLE_MIN
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        prepare(conn, settings)
        producer = producer or Producer(settings.producer_config())
        METRICS.set("ctms_worker_up", 1)
        event("worker_started", worker_id=settings.worker_id, settings=settings.describe())
        try:
            while not stop.is_set() and (max_submissions is None or processed < max_submissions):
                claim = reserve(conn)
                if claim is None:
                    stop.wait(idle)
                    idle = min(idle * 2, IDLE_MAX)
                    continue
                idle = IDLE_MIN
                processed += 1
                started = monotonic()
                try:
                    finished = process_reserved(conn, settings.staging_root, claim, producer, settings.banks,
                                                should_stop=stop.is_set)
                except Exception:
                    METRICS.add("ctms_worker_errors_total")
                    event("worker_error", logging.ERROR, exc_info=True, submission_id=claim.submission_id)
                    if conn.closed or conn.broken:
                        raise  # Let the supervisor restart with a fresh connection.
                    stop.wait(IDLE_MAX)  # The submission is parked; back off before the next claim.
                    continue
                event("submission_processed", logging.DEBUG, submission_id=claim.submission_id,
                      state="committed" if finished else "released", seconds=round(monotonic() - started, 3))
        finally:
            remaining = producer.flush(FLUSH_SECONDS)
            METRICS.set("ctms_worker_up", 0)
            event("worker_stopped", worker_id=settings.worker_id, count=processed,
                  level=logging.WARNING if remaining else logging.INFO)
    return processed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("--staging-root", help="required with --isolated-dev; --env uses CTMS_STAGING_ROOT")
    args = parser.parse_args()
    settings = settings_from_args(parser, args, kafka=True)
    if args.staging_root:
        if not args.isolated_dev:
            parser.error("--staging-root applies only to --isolated-dev; set CTMS_STAGING_ROOT instead")
        settings = isolated_dev(Path(args.staging_root))
    elif args.isolated_dev:
        parser.error("--isolated-dev needs --staging-root")
    configure_logging(settings.log_level)
    stop = threading.Event()
    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, lambda number, frame: (event("worker_stop_requested", signal=number), stop.set()))
    server = serve_metrics(settings.metrics_port) if settings.metrics_port else None
    try:
        run(settings, stop)
    finally:
        if server:
            server.shutdown()


if __name__ == "__main__":
    main()
