"""Phase 2 claim-check adapter for staged local files and PostgreSQL."""
from datetime import date
from hashlib import sha256
import json
from pathlib import Path

from psycopg.types.json import Jsonb

from .claims import ensure_lane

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
    """Atomically register a versioned submission; repeated notifications return its ID."""
    if not conn.autocommit:
        raise ValueError("supply an autocommit connection for explicit transaction boundaries")
    bank, topic = event["bank_id"], CATEGORIES[event["category"]]
    sid, eid = event["submission_id"], event["event_id"]
    if not all(isinstance(i, str) and i.strip() for i in (sid, eid)):
        raise ValueError("missing event or submission identity")
    if bank not in allowed_banks or type(event["submission_version"]) is not int or not 1 <= event["submission_version"] <= 2**63 - 1:
        raise ValueError("unknown bank or unsupported submission version")
    day = date.fromisoformat(event["business_date"])
    descriptor = {k: event[k] for k in ("bank_id", "category", "submission_version", "business_date",
                                         "manifest_uri", "checksum_sha256", "expected_rows")}
    if type(event["expected_rows"]) is not int or event["expected_rows"] < 0:
        raise ValueError("invalid expected row count")
    if "transaction_dependencies" in event:
        deps = event["transaction_dependencies"]
        if topic != "ctms.fact.features" or not isinstance(deps, list) or not deps:
            raise ValueError("transaction_dependencies requires a nonempty list on a Feature submission")
        by_id = {}
        for dep in deps:
            if not isinstance(dep, dict) or set(dep) != {"submission_id", "version"}:
                raise ValueError("each Transaction dependency requires submission_id and version")
            tx_id, version = dep["submission_id"], dep["version"]
            if (not isinstance(tx_id, str) or not tx_id.strip() or tx_id == sid or tx_id in by_id
                    or type(version) is not int or not 1 <= version <= 2**63 - 1):
                raise ValueError("invalid or repeated Transaction dependency")
            by_id[tx_id] = version
        descriptor["transaction_dependencies"] = [dict(submission_id=k, version=by_id[k]) for k in sorted(by_id)]
    with conn.transaction():
        # A historical month takes the exclusive form while checking and registering this bank.
        conn.execute("SELECT pg_advisory_xact_lock_shared(hashtext('ctms.bank_registration'),hashtext(%s))", (bank,))
        ensure_lane(conn, bank, topic)
        inserted = conn.execute(
            "INSERT INTO submissions(id,bank,topic,business_date,descriptor) VALUES (%s,%s,%s,%s,%s) "
            "ON CONFLICT DO NOTHING RETURNING id", (sid, bank, topic, day, Jsonb(descriptor))).fetchone()
        if inserted:
            if topic == "ctms.fact.features" and event["expected_rows"] and "transaction_dependencies" not in descriptor:
                raise ValueError("new nonempty Feature submissions require transaction_dependencies")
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
                raise ValueError("conflicting submission or occupied bank/topic/version")
        conn.execute("INSERT INTO gateway_events VALUES (%s,%s) ON CONFLICT DO NOTHING", (eid, sid))
        prior_event = conn.execute("SELECT submission_id FROM gateway_events WHERE id=%s", (eid,)).fetchone()
        if prior_event != (sid,):
            raise ValueError("conflicting event identity")
    return sid
