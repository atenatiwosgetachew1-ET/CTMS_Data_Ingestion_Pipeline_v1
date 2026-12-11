import json
from pathlib import Path
import unittest

ROOT = Path(__file__).resolve().parents[1]


class WireExamplesTest(unittest.TestCase):
    def test_examples_match_catalog(self):
        topics = json.loads((ROOT / "spec/topics.json").read_text())["topics"]
        examples = json.loads((ROOT / "tests/fixtures/wire-examples.json").read_text())
        self.assertEqual({example["topic"] for example in examples}, set(topics))
        timestamps = {}
        for example in examples:
            topic, value = example["topic"], example["value"]
            with self.subTest(topic=topic, key=example["key"]):
                spec = topics[topic]
                self.assertEqual(example["key"], "|".join(value[name] for name in spec["key"]))
                for name in spec["required"]:
                    self.assertNotIn(value[name].strip().lower(), {"", "n/a", "na", "null", "none", "-", "unknown", "nil"})
                for name, item in value.items():
                    kind = spec["fields"][name]
                    self.assertIn(type(item), (int, float) if kind == "number" else (str,))
                if topic in {"ctms.fact.transactions", "ctms.fact.features"}:
                    timestamps.setdefault(topic, {})[example["key"]] = value["transaction_date_time"]
        self.assertEqual(timestamps["ctms.fact.transactions"], timestamps["ctms.fact.features"])
