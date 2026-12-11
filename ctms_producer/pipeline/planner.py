"""Phase 2 claim-check adapter for staged local files and PostgreSQL."""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path

from psycopg.types.json import Jsonb

ROOT = Path(__file__).resolve().parents[2]
TOPICS = json.loads((ROOT / "spec/topics.json").read_text())["topics"]
CATEGORIES = {topic.split(".")[-1]: topic for topic in TOPICS}


def verified_bytes(root, uri, digest):
    path = (root / uri).resolve()
    if Path(uri).is_absolute() or not path.is_relative_to(root.resolve()):
        raise ValueError("staging path escapes root")
    payload = path.read_bytes()
    if sha256(payload).hexdigest() != digest:
        raise ValueError("staged object checksum mismatch")
    return payload


def checked_rows(root, uri, digest, expected):
    lines = verified_bytes(root, uri, digest).splitlines()
    if type(expected) is not int or expected != len(lines):
        raise ValueError("chunk row count mismatch")
    return lines


def register(conn, root, event, allowed_banks):
    """Atomically register a first submission; repeated notifications return its ID."""
    if not conn.autocommit:
        raise ValueError("supply an autocommit connection for explicit transaction boundaries")
    bank, topic = event["bank_id"], CATEGORIES[event["category"]]
    sid, eid = event["submission_id"], event["event_id"]
    if not all(isinstance(i, str) and i.strip() for i in (sid, eid)):
        raise ValueError("missing event or submission identity")
    if bank not in allowed_banks or type(event["submission_version"]) is not int or event["submission_version"] != 1:
        raise ValueError("unknown bank or unsupported submission version")
    day = date.fromisoformat(event["business_date"])
    descriptor = {k: event[k] for k in ("bank_id", "category", "submission_version", "business_date",
                                         "manifest_uri", "checksum_sha256", "expected_rows")}
    if type(event["expected_rows"]) is not int or event["expected_rows"] < 0:
        raise ValueError("invalid expected row count")
    with conn.transaction():
        # The unique bank/topic lane admits one synthetic submission until Phase 3 ordering exists.
        inserted = conn.execute(
            "INSERT INTO submissions(id,bank,topic,business_date,descriptor) VALUES (%s,%s,%s,%s,%s) "
            "ON CONFLICT DO NOTHING RETURNING id", (sid, bank, topic, day, Jsonb(descriptor))).fetchone()
        if inserted:
            manifest = json.loads(verified_bytes(root, event["manifest_uri"], event["checksum_sha256"]))
            if not isinstance(manifest, dict) or not isinstance(manifest.get("chunks"), list):
                raise ValueError("manifest requires a chunk list")
            total = 0
            seen = set()
            for idx, chunk in enumerate(manifest["chunks"]):
                uri = str(Path(event["manifest_uri"]).parent / chunk["uri"])
                canonical = (root / uri).resolve()
                if canonical in seen:
                    raise ValueError("duplicate chunk URI")
                seen.add(canonical)
                digest, count = chunk["checksum_sha256"], chunk["expected_rows"]
                total += len(checked_rows(root, uri, digest, count))
                conn.execute("INSERT INTO chunks VALUES (%s,%s,%s,%s,%s)", (sid, idx, uri, digest, count))
            if total != event["expected_rows"]:
                raise ValueError("manifest total mismatch")
        else:
            prior = conn.execute("SELECT descriptor FROM submissions WHERE id=%s", (sid,)).fetchone()
            if not prior or prior[0] != descriptor:
                raise ValueError("conflicting submission or occupied bank/topic lane")
        conn.execute("INSERT INTO gateway_events VALUES (%s,%s) ON CONFLICT DO NOTHING", (eid, sid))
        prior_event = conn.execute("SELECT submission_id FROM gateway_events WHERE id=%s", (eid,)).fetchone()
        if prior_event != (sid,):
            raise ValueError("conflicting event identity")
    return sid
