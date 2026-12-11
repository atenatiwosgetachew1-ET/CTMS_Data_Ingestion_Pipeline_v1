"""Single-worker Phase 1 proof on the loopback-only synthetic Compose broker."""
import argparse
from datetime import date
import json
from pathlib import Path
import resource
import time

from confluent_kafka import Producer
import polars as pl

from ctms_producer.contract.producer import Quarantine, TopicEncoder

ROOT = Path(__file__).resolve().parents[1]
STAMP = "2026-11-01T07:30:15+03:00"
BANKS = tuple(f"B{i:02}" for i in range(1, 36))
TOPICS = json.loads((ROOT / "spec/topics.json").read_text())["topics"]


def synthetic_batches(batch_size, *, include_invalid=False):
    """Cycle all 210 feeds with representative field widths and paired transaction IDs."""
    seq = 0
    while True:
        for bank in BANKS:
            references = {}
            for topic, spec in TOPICS.items():
                # Populate every field so validation and serialization costs include wide rows.
                fields = {}
                for field, kind in spec["fields"].items():
                    fields[field] = {"date": "2020-01-01", "datetime": STAMP, "number": 12.5,
                                     "text": "synthetic field value"}[kind]
                fields["bank_id"] = bank
                rows = []
                for index in range(seq, seq + batch_size):
                    row = fields.copy()
                    for name in spec["key"][1:]:
                        row[name] = f"{name}-{index}"
                    if spec["table"] == "transaction":
                        references[(bank, row["transaction_id"])] = row["transaction_date_time"]
                    if include_invalid and index == seq:
                        row["bank_id"] = "N/A"
                    rows.append(row)
                yield bank, topic, pl.DataFrame(rows), references
        seq += batch_size


def run(target):
    producer = Producer({"bootstrap.servers": "127.0.0.1:19092", "acks": "all",
                         "enable.idempotence": True, "partitioner": "murmur2_random",
                         "compression.type": "zstd", "linger.ms": 5, "message.timeout.ms": 30000,
                         "queue.buffering.max.kbytes": 65536, "allow.auto.create.topics": False})
    sent = acknowledged = wire_bytes = 0
    errors = []

    def delivered(error, message):
        nonlocal acknowledged
        if error:
            if not errors:
                errors.append(str(error))
        else:
            acknowledged += 1

    started = time.monotonic()
    cpu_start = time.process_time()
    for bank, topic, frame, refs in synthetic_batches(512):
        encoder = TopicEncoder(TOPICS[topic], bank, allowed_banks=BANKS, as_of=date(2026, 11, 1))
        for msg in encoder.encode_batch(frame.head(target - sent), transaction_dates=refs):
            if isinstance(msg, Quarantine) or msg.issues:
                raise RuntimeError("unexpected rejection or field issue in clean benchmark")
            while True:
                if errors:
                    raise RuntimeError(errors[0])
                try:
                    producer.produce(topic, key=msg.key, value=msg.value, on_delivery=delivered)
                    break
                except BufferError:
                    producer.poll(0.1)
            sent += 1
            wire_bytes += len(msg.value)
        producer.poll(0)
        if sent == target:
            break
    if producer.flush(60) or errors or acknowledged != target:
        raise RuntimeError(f"acknowledgements {acknowledged}/{target}, errors={errors}")
    elapsed = time.monotonic() - started
    cpu = time.process_time() - cpu_start
    return dict(acknowledged=acknowledged, seconds=elapsed, worker_cpu_seconds=cpu,
                messages_per_second=acknowledged / elapsed, messages_per_worker_cpu_second=acknowledged / cpu,
                average_value_bytes=wire_bytes / sent, peak_worker_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--isolated-dev", action="store_true", required=True)
    parser.add_argument("--messages", type=int, default=1_000_000)
    args = parser.parse_args()
    if args.messages < 1:
        parser.error("messages must be positive")
    print(json.dumps(run(args.messages), indent=2))
