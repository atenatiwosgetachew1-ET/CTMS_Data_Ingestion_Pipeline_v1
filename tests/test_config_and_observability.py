"""Offline tests for deployed settings, secret handling, structured logs, metrics and migration naming."""
import io
import json
import logging
import sys
from pathlib import Path
import tempfile
import unittest

from ctms_producer.config import ConfigError, from_environment, isolated_dev
from ctms_producer.observability import (JsonFormatter, Metrics, configure_logging, escape_label, event,
                                         format_labels)
from ctms_producer.pipeline.health import prometheus
from ctms_producer.pipeline.migrate import SchemaError, migrations


class SettingsTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.env = {"CTMS_PG_DSN": "postgresql://ctms_worker:s3cret@db.internal:5432/ctms",
                    "CTMS_BANKS": "B01, B02", "CTMS_STAGING_ROOT": str(self.dir),
                    "CTMS_KAFKA_BOOTSTRAP": "kafka-1:9093", "CTMS_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
                    "CTMS_KAFKA_SASL_MECHANISM": "SCRAM-SHA-512", "CTMS_KAFKA_USERNAME": "ctms-producer",
                    "CTMS_KAFKA_PASSWORD": "kafka-secret"}

    def error(self, env, kafka=True):
        with self.assertRaises(ConfigError) as caught:
            from_environment(env, kafka=kafka)
        return str(caught.exception)

    def test_complete_environment(self):
        settings = from_environment(self.env, kafka=True)
        self.assertEqual(settings.banks, ("B01", "B02"))
        config = settings.producer_config()
        self.assertEqual((config["acks"], config["enable.idempotence"], config["security.protocol"],
                          config["sasl.mechanism"], config["sasl.password"]),
                         ("all", True, "SASL_SSL", "SCRAM-SHA-512", "kafka-secret"))
        self.assertEqual(settings.describe()["database"], "db.internal:5432/ctms")

    def test_secrets_never_appear_in_repr_or_description(self):
        settings = from_environment(self.env, kafka=True)
        for text in (repr(settings), json.dumps(settings.describe())):
            self.assertNotIn("s3cret", text)
            self.assertNotIn("kafka-secret", text)
            self.assertNotIn("ctms_worker", text)

    def test_secret_files_and_conflicts(self):
        (self.dir / "dsn").write_text(self.env["CTMS_PG_DSN"] + "\n")
        (self.dir / "kafka").write_text("from-file\n")
        env = {**self.env, "CTMS_PG_DSN_FILE": str(self.dir / "dsn"), "CTMS_KAFKA_PASSWORD_FILE": str(self.dir / "kafka")}
        del env["CTMS_PG_DSN"], env["CTMS_KAFKA_PASSWORD"]
        settings = from_environment(env, kafka=True)
        self.assertEqual((settings.pg_dsn, settings.producer_config()["sasl.password"]),
                         (self.env["CTMS_PG_DSN"], "from-file"))
        self.assertIn("not both", self.error({**env, "CTMS_PG_DSN": "postgresql://x@y/z"}))
        self.assertIn("cannot be read", self.error({**env, "CTMS_PG_DSN_FILE": str(self.dir / "missing")}))

    def test_missing_and_invalid_settings_name_the_variable_only(self):
        for name in ("CTMS_PG_DSN", "CTMS_BANKS", "CTMS_STAGING_ROOT", "CTMS_KAFKA_BOOTSTRAP",
                     "CTMS_KAFKA_SECURITY_PROTOCOL", "CTMS_KAFKA_USERNAME", "CTMS_KAFKA_PASSWORD"):
            env = dict(self.env)
            del env[name]
            message = self.error(env)
            self.assertIn(name, message)
            self.assertNotIn("s3cret", message)
        self.assertIn("synthetic development password",
                      self.error({**self.env, "CTMS_PG_DSN": "postgresql://ctms:synthetic-dev-only@h/ctms"}))
        self.assertIn("distinct", self.error({**self.env, "CTMS_BANKS": "B01,B01"}))
        self.assertIn("distinct", self.error({**self.env, "CTMS_BANKS": "B01,bad bank"}))
        self.assertIn("absolute", self.error({**self.env, "CTMS_STAGING_ROOT": "relative/path"}))
        self.assertIn("SASL_SSL", self.error({**self.env, "CTMS_KAFKA_SECURITY_PROTOCOL": "TLS"}))
        self.assertIn("SCRAM", self.error({**self.env, "CTMS_KAFKA_SASL_MECHANISM": "GSSAPI"}))
        self.assertIn("port", self.error({**self.env, "CTMS_METRICS_PORT": "70000"}))
        self.assertIn("LOG_LEVEL", self.error({**self.env, "CTMS_LOG_LEVEL": "LOUD"}))

    def test_plaintext_kafka_needs_an_explicit_exception(self):
        env = {**self.env, "CTMS_KAFKA_SECURITY_PROTOCOL": "PLAINTEXT"}
        self.assertIn("CTMS_ALLOW_PLAINTEXT_KAFKA", self.error(env))
        settings = from_environment({**env, "CTMS_ALLOW_PLAINTEXT_KAFKA": "1"}, kafka=True)
        self.assertNotIn("sasl.password", settings.producer_config())

    def test_operator_commands_need_no_kafka_settings(self):
        env = {k: v for k, v in self.env.items() if not k.startswith("CTMS_KAFKA")}
        settings = from_environment(env)
        self.assertIsNone(settings.kafka_bootstrap)
        with self.assertRaises(ConfigError):
            settings.producer_config()

    def test_isolated_dev_keeps_synthetic_loopback_settings(self):
        settings = isolated_dev()
        self.assertTrue(settings.apply_schema)
        self.assertEqual(len(settings.banks), 35)
        self.assertEqual(settings.producer_config()["bootstrap.servers"], "127.0.0.1:19092")
        self.assertFalse(from_environment(self.env, kafka=True).apply_schema)


class ObservabilityTests(unittest.TestCase):
    def test_json_log_lines_drop_unlisted_fields(self):
        stream = io.StringIO()
        configure_logging("DEBUG", stream)
        self.addCleanup(configure_logging, "WARNING", io.StringIO())
        event("chunk_committed", submission_id="s1", bank="B01", acknowledged=5,
              account_number="Acc-SECRET", value=b"row bytes")
        line = json.loads(stream.getvalue())
        self.assertEqual((line["event"], line["level"], line["submission_id"], line["acknowledged"]),
                         ("chunk_committed", "INFO", "s1", 5))
        self.assertNotIn("account_number", line)
        self.assertNotIn("Acc-SECRET", stream.getvalue())

    def test_exceptions_log_their_type_without_the_message(self):
        try:
            raise ValueError("row contained Acc-SECRET")
        except ValueError:
            record = logging.LogRecord("ctms", logging.ERROR, __file__, 1, "worker_error", (), True)
            record.exc_info = sys.exc_info()
        text = JsonFormatter().format(record)
        self.assertEqual(json.loads(text)["exception"], "ValueError")
        self.assertNotIn("Acc-SECRET", text)

    def test_metrics_render_prometheus_text(self):
        metrics = Metrics()
        metrics.add("ctms_rows_acknowledged_total", 3, bank="B01", topic="t")
        metrics.add("ctms_rows_acknowledged_total", 2, bank="B01", topic="t")
        metrics.set("ctms_worker_up", 1)
        metrics.add("ctms_chunk_seconds_sum", 0.25, bank="B01", topic="t")
        text = metrics.render()
        self.assertIn('ctms_rows_acknowledged_total{bank="B01",topic="t"} 5', text)
        self.assertIn("# TYPE ctms_worker_up gauge\nctms_worker_up 1", text)
        self.assertIn('ctms_chunk_seconds_sum{bank="B01",topic="t"} 0.25', text)
        self.assertEqual(text.count("# TYPE ctms_rows_acknowledged_total"), 1)
        with self.assertRaises(KeyError):
            metrics.add("ctms_undeclared_total")

    def test_label_escaping(self):
        self.assertEqual(escape_label('a\\b"c\nd'), 'a\\\\b\\"c\\nd')
        self.assertEqual(format_labels((("bank", "B01"),)), '{bank="B01"}')

    def test_health_prometheus_reports_every_check(self):
        text = prometheus({"parked": [{}, {}], "paused_scopes": []})
        self.assertIn('ctms_health_attention_rows{check="parked"} 2', text)
        self.assertIn('ctms_health_attention_rows{check="paused_scopes"} 0', text)


class MigrationNamingTests(unittest.TestCase):
    def test_baseline_then_numbered_files_without_gaps(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            self.assertEqual([v for v, _ in migrations(directory)], ["0001_baseline"])
            (directory / "0002_add_index.sql").write_text("SELECT 1;")
            (directory / "README.md").write_text("ignored")
            self.assertEqual([v for v, _ in migrations(directory)], ["0001_baseline", "0002_add_index"])
            (directory / "0004_skip.sql").write_text("SELECT 1;")
            with self.assertRaisesRegex(SchemaError, "0003"):
                migrations(directory)
            (directory / "0004_skip.sql").unlink()
            (directory / "0003_Bad-Name.sql").write_text("SELECT 1;")
            with self.assertRaises(SchemaError):
                migrations(directory)

    def test_shipped_directory_is_valid(self):
        self.assertEqual(migrations()[0][0], "0001_baseline")


if __name__ == "__main__":
    unittest.main()
