"""Shared PostgreSQL token buckets for admission to the Kafka producer queue."""
import argparse
from contextlib import contextmanager
import json
from time import monotonic

import psycopg
from psycopg.pq import TransactionStatus


def configure_limit(conn, scope, rate):
    if rate is None:
        conn.execute("DELETE FROM delivery_rate_limits WHERE scope=%s", (scope,))
        return
    if type(rate) is not int or not 1 <= rate <= 2**31 - 1:
        raise ValueError("messages per second must be a positive PostgreSQL integer")
    # Repeated configuration must not refill a depleted bucket. Accrue at the old rate first.
    conn.execute("""
        INSERT INTO delivery_rate_limits AS b (scope,messages_per_second,tokens) VALUES (%s,%s,%s)
        ON CONFLICT (scope) DO UPDATE SET messages_per_second=excluded.messages_per_second,
            tokens=least(excluded.messages_per_second, b.messages_per_second,
                b.tokens + b.messages_per_second * greatest(0, extract(epoch FROM excluded.refilled_at-b.refilled_at))),
            refilled_at=greatest(b.refilled_at,excluded.refilled_at)
        WHERE b.messages_per_second <> excluded.messages_per_second
    """, (scope, rate, rate))


def take_tokens(conn, bank, requested):
    """Debit both configured scopes atomically. A denied request spends no tokens."""
    if not conn.autocommit or conn.info.transaction_status != TransactionStatus.IDLE:
        raise ValueError("rate admission requires an idle autocommit connection")
    if type(requested) is not int or requested < 1:
        raise ValueError("requested token count must be positive")
    granted, wait = conn.execute("""
        WITH locked AS MATERIALIZED (
            SELECT * FROM delivery_rate_limits WHERE scope IN ('global', %s) ORDER BY scope FOR UPDATE
        ), balances AS (
            SELECT scope, messages_per_second, greatest(refilled_at,statement_timestamp()) AS at,
                   least(messages_per_second, tokens + messages_per_second *
                         greatest(0, extract(epoch FROM statement_timestamp()-refilled_at))) AS available
            FROM locked
        ), offer AS (
            SELECT least(%s::integer, floor(min(available))::integer) AS granted,
                   coalesce(max(greatest(0, 1-available)/messages_per_second),0) AS wait
            FROM balances
        ), debit AS (
            UPDATE delivery_rate_limits b SET tokens=v.available-o.granted, refilled_at=v.at
            FROM balances v CROSS JOIN offer o WHERE b.scope=v.scope AND o.granted>0
        )
        SELECT granted,wait FROM offer
    """, (bank, requested)).fetchone()
    return granted, float(wait)


class SendAllowance:
    """Small, short-lived grants bound the effect of live configuration changes."""

    def __init__(self, conn, bank):
        self.conn = conn
        self.bank = bank
        self.remaining = 0
        self.expires = 0.0

    def acquire(self, pending_rows, producer, errors):
        while self.remaining == 0 or monotonic() >= self.expires:
            if errors:
                raise RuntimeError("delivery error while awaiting rate allowance")
            self.remaining, wait = take_tokens(self.conn, self.bank, min(32, pending_rows))
            self.expires = monotonic() + 0.1
            if self.remaining == 0:
                producer.poll(min(wait, 0.1))
        self.remaining -= 1


@contextmanager
def admission_connection(worker_conn):
    # Token debits must survive a rollback of the longer chunk transaction.
    path = worker_conn.execute("SHOW search_path").fetchone()[0]
    with psycopg.connect(worker_conn.info.dsn, password=worker_conn.info.password, autocommit=True) as conn:
        conn.execute("SELECT set_config('search_path',%s,false)", (path,))
        yield conn


if __name__ == "__main__":
    from ctms_producer.config import add_environment_arguments, settings_from_args
    from .migrate import prepare

    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("scope", metavar="global|BANK")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--set", type=int, dest="rate", metavar="MESSAGES_PER_SECOND")
    action.add_argument("--clear", action="store_true")
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    if args.scope not in ("global", *settings.banks):
        parser.error("scope must be global or a configured bank")
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        prepare(conn, settings)
        if args.clear or args.rate is not None:
            try:
                configure_limit(conn, args.scope, args.rate)
            except ValueError as exc:
                parser.error(str(exc))
        row = conn.execute("SELECT messages_per_second FROM delivery_rate_limits WHERE scope=%s",
                           (args.scope,)).fetchone()
        print(json.dumps({"scope": args.scope, "messages_per_second": row[0] if row else None}))
