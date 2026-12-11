"""Generate or verify the CTMS wire field catalog from the supplied Markdown contract."""
import argparse
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "docs/PRODUCER_CONTRACT.md"
OUTPUT = ROOT / "spec/topics.json"


def section(document, number):
    return document.split(f"\n## {number}. ", 1)[1].split("\n## ", 1)[0]


def topic_rows(document, number):
    rows = {}
    for topic, value in re.findall(r"^\| `(ctms\.[\w.]+)` \| (.+) \|$", section(document, number), re.M):
        if topic in rows:
            raise ValueError(f"Duplicate topic in section {number}: {topic}")
        rows[topic] = value
    return rows


def catalog(document):
    keys = topic_rows(document, 3)
    mandatory = topic_rows(document, 4)
    topics = {}
    blocks = section(document, 9).split("\n### ")[1:]
    for block in blocks:
        heading, body = block.split("\n", 1)
        match = re.fullmatch(r"`(\w+)` — topic `([\w.]+)` — (\d+) fields", heading)
        if not match:
            raise ValueError(f"Unexpected schema heading: {heading}")
        table, topic, total = match.groups()
        fields = {}
        for kind, count, names in re.findall(r"^- \*\*(\w+)\*\* \((\d+)\): (.+)$", body, re.M):
            group = re.findall(r"`(\w+)`", names)
            if kind not in {"text", "number", "date", "datetime"} or len(group) != int(count):
                raise ValueError(f"Invalid field group: {topic} {kind}")
            for name in group:
                if name in fields:
                    raise ValueError(f"Duplicate field: {topic}.{name}")
                fields[name] = kind
        key = re.findall(r"<(\w+)>", keys[topic])
        required = re.findall(r"`(\w+)`", mandatory[topic])
        if (topic in topics or len(fields) != int(total) or key[:1] != ["bank_id"]
                or not set(key) <= set(required) <= fields.keys()):
            raise ValueError(f"Inconsistent schema, identity or mandatory fields: {topic}")
        topics[topic] = dict(table=table, key=key, required=required, fields=fields)
    if len(topics) != 6 or topics.keys() != keys.keys() or topics.keys() != mandatory.keys():
        raise ValueError("Sections 3, 4 and 9 must describe the same six topics")
    revision = re.search(r"^\*\*Last updated:\*\* (\d{4}-\d{2}-\d{2})$", document, re.M)
    if not revision:
        raise ValueError("Contract revision missing")
    return dict(revision=revision[1], topics=topics)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    content = json.dumps(catalog(SOURCE.read_text(encoding="utf-8")), indent=2) + "\n"
    if args.check:
        if OUTPUT.read_text(encoding="utf-8") != content:
            raise SystemExit("Catalog differs from contract. Regenerate and review.")
    else:
        OUTPUT.write_text(content, encoding="utf-8")
