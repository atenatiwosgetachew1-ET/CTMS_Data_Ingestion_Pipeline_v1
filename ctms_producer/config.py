"""Runtime settings for the isolated synthetic stack or a deployed environment.

`--isolated-dev` keeps the loopback Compose endpoints and synthetic banks. `--env` reads every
setting from `CTMS_*` environment variables and never falls back to development values. A secret can
be given directly or, preferably, as a file path in the matching `*_FILE` variable (Docker and
Kubernetes secret mounts). Secrets are excluded from `repr` and from `describe()`.
"""
from dataclasses import dataclass, field
import os
from pathlib import Path
import re
import socket
from urllib.parse import urlsplit

from ctms_producer.pipeline import demo

KAFKA_DEFAULTS = {"enable.idempotence": True, "acks": "all", "partitioner": "murmur2_random",
                  "allow.auto.create.topics": False, "compression.type": "zstd", "message.timeout.ms": 15000}
SECURITY_PROTOCOLS = {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}
SASL_MECHANISMS = {"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"}
BANK_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,31}")
DEV_SECRET = "synthetic-dev-only"


class ConfigError(ValueError):
    """A missing or invalid setting. The message names the variable, never its value."""


@dataclass(frozen=True)
class Settings:
    mode: str
    banks: tuple
    staging_root: Path | None
    worker_id: str
    kafka_bootstrap: str | None
    pg_dsn: str = field(repr=False)
    kafka_security: dict = field(default_factory=dict, repr=False)
    log_level: str = "INFO"
    metrics_port: int | None = None
    apply_schema: bool = False  # Only the isolated stack applies schema.sql on demand.

    def producer_config(self, **overrides):
        if self.kafka_bootstrap is None:
            raise ConfigError("this command was started without Kafka settings")
        return {**KAFKA_DEFAULTS, "bootstrap.servers": self.kafka_bootstrap, **self.kafka_security, **overrides}

    def describe(self):
        """Settings safe to log: no passwords, no DSN credentials."""
        parts = urlsplit(self.pg_dsn) if "://" in self.pg_dsn else None
        database = (f"{parts.hostname}:{parts.port or 5432}{parts.path}" if parts and parts.hostname
                    else "<key/value DSN>")
        return dict(mode=self.mode, worker_id=self.worker_id, banks=len(self.banks), database=database,
                    kafka_bootstrap=self.kafka_bootstrap,
                    kafka_security_protocol=(self.kafka_security.get("security.protocol", "PLAINTEXT")
                                             if self.kafka_bootstrap else None),
                    staging_root=str(self.staging_root) if self.staging_root else None,
                    metrics_port=self.metrics_port, log_level=self.log_level)


def isolated_dev(staging_root=None):
    return Settings(mode="isolated-dev", banks=demo.BANKS, staging_root=staging_root,
                    worker_id=_default_worker_id(), kafka_bootstrap=demo.BROKER, pg_dsn=demo.DSN,
                    apply_schema=True)


def from_environment(environ=None, *, kafka=False):
    """Only the worker needs Kafka; operator commands run without Kafka credentials."""
    env = os.environ if environ is None else environ
    dsn = _secret(env, "CTMS_PG_DSN", required=True)
    if DEV_SECRET in dsn:
        raise ConfigError("CTMS_PG_DSN uses the synthetic development password")
    bootstrap = _required(env, "CTMS_KAFKA_BOOTSTRAP") if kafka else None
    banks = tuple(b.strip() for b in _required(env, "CTMS_BANKS").split(",") if b.strip())
    if not banks or len(set(banks)) != len(banks) or not all(BANK_ID.fullmatch(b) for b in banks):
        raise ConfigError("CTMS_BANKS must be a comma-separated list of distinct bank identifiers")
    staging = Path(_required(env, "CTMS_STAGING_ROOT"))
    if not staging.is_absolute() or not staging.is_dir():
        raise ConfigError("CTMS_STAGING_ROOT must be an existing absolute directory")
    level = env.get("CTMS_LOG_LEVEL", "INFO").upper()
    if level not in {"DEBUG", "INFO", "WARNING", "ERROR"}:
        raise ConfigError("CTMS_LOG_LEVEL must be DEBUG, INFO, WARNING or ERROR")
    port = env.get("CTMS_METRICS_PORT")
    if port is not None:
        if not port.isdigit() or not 1 <= int(port) <= 65535:
            raise ConfigError("CTMS_METRICS_PORT must be a TCP port number")
        port = int(port)
    return Settings(mode="env", banks=banks, staging_root=staging,
                    worker_id=env.get("CTMS_WORKER_ID") or _default_worker_id(), kafka_bootstrap=bootstrap,
                    pg_dsn=dsn, kafka_security=_kafka_security(env) if kafka else {}, log_level=level, metrics_port=port)


def _kafka_security(env):
    protocol = _required(env, "CTMS_KAFKA_SECURITY_PROTOCOL").upper()
    if protocol not in SECURITY_PROTOCOLS:
        raise ConfigError("CTMS_KAFKA_SECURITY_PROTOCOL must be one of " + ", ".join(sorted(SECURITY_PROTOCOLS)))
    if protocol == "PLAINTEXT" and env.get("CTMS_ALLOW_PLAINTEXT_KAFKA") != "1":
        raise ConfigError("PLAINTEXT Kafka needs CTMS_ALLOW_PLAINTEXT_KAFKA=1 as an explicit exception")
    security = {"security.protocol": protocol}
    if protocol.startswith("SASL"):
        mechanism = _required(env, "CTMS_KAFKA_SASL_MECHANISM").upper()
        if mechanism not in SASL_MECHANISMS:
            raise ConfigError("CTMS_KAFKA_SASL_MECHANISM must be one of " + ", ".join(sorted(SASL_MECHANISMS)))
        security.update({"sasl.mechanism": mechanism, "sasl.username": _required(env, "CTMS_KAFKA_USERNAME"),
                         "sasl.password": _secret(env, "CTMS_KAFKA_PASSWORD", required=True)})
    if protocol.endswith("SSL"):
        ca = env.get("CTMS_KAFKA_SSL_CA_LOCATION")
        if ca:
            if not Path(ca).is_file():
                raise ConfigError("CTMS_KAFKA_SSL_CA_LOCATION must name a readable file")
            security["ssl.ca.location"] = ca
    return security


def _required(env, name):
    value = env.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is required")
    return value


def _secret(env, name, *, required):
    direct, path = env.get(name), env.get(name + "_FILE")
    if direct and path:
        raise ConfigError(f"set {name} or {name}_FILE, not both")
    if path:
        try:
            value = Path(path).read_text().rstrip("\r\n")
        except OSError:
            raise ConfigError(f"{name}_FILE cannot be read") from None
    else:
        value = direct or ""
    if required and not value.strip():
        raise ConfigError(f"{name} or {name}_FILE is required")
    return value


def _default_worker_id():
    return f"{socket.gethostname()}-{os.getpid()}"


def add_environment_arguments(parser):
    """Every command names its environment explicitly; there is no default."""
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--isolated-dev", action="store_true",
                       help="use the loopback Compose stack and synthetic banks")
    group.add_argument("--env", action="store_true", help="read CTMS_* settings from the environment")


def settings_from_args(parser, args, *, kafka=False):
    if args.isolated_dev:
        return isolated_dev()
    try:
        return from_environment(kafka=kafka)
    except ConfigError as exc:
        parser.error(str(exc))
