"""Apply versioned control-plane migrations, or report their status, under an exclusive lock.

`schema.sql` is the `0001_baseline` migration. Later changes live in `migrations/NNNN_name.sql`.
Each applied file's SHA-256 is recorded; an edited applied file stops every migration and every
deployed command until it is resolved.
"""
import argparse
from hashlib import sha256
import json
from pathlib import Path
import re

import psycopg

from ctms_producer.config import add_environment_arguments, settings_from_args
from .demo import SCHEMA

DIRECTORY = Path(__file__).with_name("migrations")
NAME = re.compile(r"(\d{4})_[a-z0-9_]+\.sql")
LOCK = "SELECT pg_advisory_xact_lock(hashtext('ctms.schema_migrations'))"
TABLE = """
CREATE TABLE IF NOT EXISTS schema_migrations (
    version text PRIMARY KEY,
    checksum_sha256 text NOT NULL,
    applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    applied_by text NOT NULL DEFAULT current_user
)
"""


class SchemaError(RuntimeError):
    """The database schema does not match the migrations shipped with this release."""


def migrations(directory=DIRECTORY):
    """Ordered (version, path) pairs: the baseline, then numbered files without gaps."""
    found = [("0001_baseline", SCHEMA)]
    files = sorted(p for p in directory.glob("*.sql"))
    for expected, path in enumerate(files, 2):
        match = NAME.fullmatch(path.name)
        if not match or int(match.group(1)) != expected:
            raise SchemaError(f"migration {path.name} must be named {expected:04d}_<name>.sql")
        found.append((path.stem, path))
    return found


def checksum(path):
    return sha256(Path(path).read_bytes()).hexdigest()


def status(conn, directory=DIRECTORY):
    """Return applied, pending and changed versions without modifying the database."""
    exists = conn.execute("SELECT to_regclass('schema_migrations') IS NOT NULL").fetchone()[0]
    applied = dict(conn.execute("SELECT version, checksum_sha256 FROM schema_migrations").fetchall()) if exists else {}
    shipped = migrations(directory)
    known = {version for version, _ in shipped}
    return dict(
        applied=sorted(applied),
        pending=[version for version, path in shipped if version not in applied],
        changed=[version for version, path in shipped if version in applied and applied[version] != checksum(path)],
        unknown=sorted(set(applied) - known),  # Applied by a newer release than this one.
    )


def apply(conn, directory=DIRECTORY):
    """Apply every pending migration in one transaction. Returns the versions applied."""
    if not conn.autocommit:
        raise ValueError("migrations require an autocommit connection for explicit transaction boundaries")
    with conn.transaction():
        conn.execute(LOCK)
        conn.execute(TABLE)
        current = status(conn, directory)
        if current["changed"] or current["unknown"]:
            raise SchemaError(f"refusing to migrate: changed {current['changed']}, unknown {current['unknown']}")
        paths = dict(migrations(directory))
        for version in current["pending"]:
            conn.execute(paths[version].read_text())
            conn.execute("INSERT INTO schema_migrations (version, checksum_sha256) VALUES (%s, %s)",
                         (version, checksum(paths[version])))
        return current["pending"]


def ensure_current(conn, directory=DIRECTORY):
    """Deployed commands need every migration this release ships, unchanged.

    Versions applied by a newer release are allowed: migrations are additive, so a rolled-back
    release keeps working on the newer schema. `apply` still refuses to run in that state.
    """
    current = status(conn, directory)
    if current["pending"] or current["changed"]:
        raise SchemaError("control-plane schema is not current; run `python3 -m ctms_producer.pipeline.migrate "
                          f"--env apply` first ({json.dumps(current)})")


def prepare(conn, settings, directory=DIRECTORY):
    """Isolated development applies the idempotent schema on demand; deployments must be migrated."""
    if settings.apply_schema:
        conn.execute(SCHEMA.read_text())
        for _, path in migrations(directory)[1:]:
            conn.execute(path.read_text())
    else:
        ensure_current(conn, directory)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    add_environment_arguments(parser)
    parser.add_argument("action", choices=("status", "apply"))
    args = parser.parse_args()
    settings = settings_from_args(parser, args)
    with psycopg.connect(settings.pg_dsn, autocommit=True) as conn:
        try:
            result = apply(conn) if args.action == "apply" else status(conn)
        except SchemaError as exc:
            parser.exit(2, f"{exc}\n")
    print(json.dumps({"applied_now": result} if args.action == "apply" else result, indent=2))
    if args.action == "status" and (result["pending"] or result["changed"] or result["unknown"]):
        raise SystemExit(1)
