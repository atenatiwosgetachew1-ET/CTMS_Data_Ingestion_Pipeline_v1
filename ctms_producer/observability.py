"""Structured JSON logs and Prometheus metrics for producer workers, using only the standard library.

Log records carry identifiers, counts and durations only. Field values from bank rows never reach a
log line: `event()` accepts only allow-listed keys and drops anything else.
"""
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import threading

LOGGER = logging.getLogger("ctms")
LOGGER.addHandler(logging.NullHandler())  # Silent until a command configures logging.

# Keys a log event may carry. Row content, keys and DSNs are deliberately absent.
ALLOWED_FIELDS = frozenset({
    "submission_id", "bank", "topic", "ordinal", "version", "acknowledged", "rejected", "chunks",
    "seconds", "failure", "worker_id", "state", "count", "applied", "settings", "signal", "idle_seconds",
})


class JsonFormatter(logging.Formatter):
    def format(self, record):
        entry = {"ts": datetime.fromtimestamp(record.created, timezone.utc).isoformat(timespec="milliseconds"),
                 "level": record.levelname, "logger": record.name, "event": record.getMessage()}
        entry.update(getattr(record, "ctms_fields", {}))
        if record.exc_info:
            # Exception type only: messages can quote source data.
            entry["exception"] = record.exc_info[0].__name__
        return json.dumps(entry, default=str, separators=(",", ":"))


def configure_logging(level="INFO", stream=None):
    handler = logging.StreamHandler(stream)
    handler.setFormatter(JsonFormatter())
    LOGGER.handlers[:] = [handler]
    LOGGER.setLevel(level)
    LOGGER.propagate = False
    return LOGGER


def event(name, level=logging.INFO, exc_info=False, **fields):
    safe = {k: v for k, v in fields.items() if k in ALLOWED_FIELDS}
    LOGGER.log(level, name, extra={"ctms_fields": safe}, exc_info=exc_info)


class Metrics:
    """Thread-safe counters and gauges rendered in Prometheus text format 0.0.4."""

    HELP = {
        "ctms_rows_acknowledged_total": ("counter", "Rows acknowledged by Kafka and checkpointed."),
        "ctms_rows_rejected_total": ("counter", "Rows quarantined by contract validation."),
        "ctms_chunks_committed_total": ("counter", "Chunks whose receipt was committed."),
        "ctms_chunk_seconds_sum": ("counter", "Total time from chunk start to committed receipt."),
        "ctms_submissions_committed_total": ("counter", "Submissions fully delivered and committed."),
        "ctms_delivery_failures_total": ("counter", "Chunk deliveries that failed; the submission is parked when ownership allows."),
        "ctms_worker_errors_total": ("counter", "Unexpected errors in the worker loop."),
        "ctms_worker_last_commit_timestamp_seconds": ("gauge", "Unix time of the last committed chunk."),
        "ctms_worker_up": ("gauge", "1 while the worker loop is running."),
    }

    def __init__(self):
        self._lock = threading.Lock()
        self._values = {}

    def add(self, name, value=1, **labels):
        self._check(name)
        key = (name, tuple(sorted(labels.items())))
        with self._lock:
            self._values[key] = self._values.get(key, 0) + value

    def set(self, name, value, **labels):
        self._check(name)
        with self._lock:
            self._values[(name, tuple(sorted(labels.items())))] = value

    def value(self, name, **labels):
        with self._lock:
            return self._values.get((name, tuple(sorted(labels.items()))), 0)

    def _check(self, name):
        if name not in self.HELP:
            raise KeyError(f"undeclared metric {name}")

    def render(self):
        with self._lock:
            items = sorted(self._values.items())
        lines, declared = [], set()
        for (name, labels), value in items:
            if name not in declared:
                kind, text = self.HELP[name]
                lines += [f"# HELP {name} {text}", f"# TYPE {name} {kind}"]
                declared.add(name)
            lines.append(f"{name}{format_labels(labels)} {format_value(value)}")
        return "\n".join(lines) + "\n"


def escape_label(value):
    return str(value).replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


def format_labels(labels):
    if not labels:
        return ""
    return "{" + ",".join(f'{key}="{escape_label(value)}"' for key, value in labels) + "}"


def format_value(value):
    return repr(float(value)) if isinstance(value, float) else str(value)


METRICS = Metrics()


def record_chunk(bank, topic, acknowledged, rejected, seconds, when):
    METRICS.add("ctms_rows_acknowledged_total", acknowledged, bank=bank, topic=topic)
    METRICS.add("ctms_rows_rejected_total", rejected, bank=bank, topic=topic)
    METRICS.add("ctms_chunks_committed_total", 1, bank=bank, topic=topic)
    METRICS.add("ctms_chunk_seconds_sum", seconds, bank=bank, topic=topic)
    METRICS.set("ctms_worker_last_commit_timestamp_seconds", when)


def serve_metrics(port, metrics=METRICS, host="0.0.0.0"):
    """Serve GET /metrics on a daemon thread. Returns the server so callers can shut it down."""

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/metrics":
                self.send_error(404)
                return
            body = metrics.render().encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):  # Scrapes are not worth a log line each.
            pass

    server = ThreadingHTTPServer((host, port), Handler)
    threading.Thread(target=server.serve_forever, name="ctms-metrics", daemon=True).start()
    return server
