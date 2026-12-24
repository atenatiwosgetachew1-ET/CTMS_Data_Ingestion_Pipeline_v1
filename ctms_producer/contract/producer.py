"""Encode a mapped bank row to one Kafka key/value pair, without producing it."""
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, InvalidOperation
from functools import lru_cache
import json
import math

import orjson
import polars as pl

from .dates import normalize_date
from .keys import build_key, _NULL_TOKENS


_NULL_TOKEN_MAX = max(map(len, _NULL_TOKENS))
_COORDINATE_LIMITS = {"latitude": 90, "longitude": 180}
_FUTURE_CHECKED = frozenset({"date_of_birth", "account_open_date", "last_kyc_date"})
_COLUMN_CACHE_LIMIT = 4096  # Bounds memory if a feed carries many distinct unknown columns.


class Quarantine(ValueError):
    """A row-level rejection. Attributes identify the reason without logging data."""

    def __init__(self, reason, field=None):
        self.reason = reason
        self.field = field
        super().__init__(reason, field)


@dataclass(frozen=True)
class Message:
    key: bytes
    value: bytes
    issues: tuple  # (reason, field) pairs for per-bank counters


def reject_constant(token):
    raise ValueError("non-finite JSON literal")


def number(value):
    if type(value) is int:
        if -(2**63) <= value < 2**64:
            return value
        raise ValueError("integer outside serializer range")
    if type(value) is float and math.isfinite(value):
        return value
    if isinstance(value, (str, Decimal)):
        try:
            decimal = Decimal(value)
        except InvalidOperation as exc:
            raise ValueError("invalid number") from exc
        if decimal.is_finite():
            if decimal == decimal.to_integral_value() and -(2**63) <= decimal < 2**64:
                return int(decimal)
            converted = float(decimal)
            if math.isfinite(converted) and Decimal(str(converted)) == decimal:
                return converted
    raise ValueError("invalid or unrepresentable number")


class TopicEncoder:
    def __init__(self, spec, bank_id, *, allowed_banks, as_of: date, aliases=None, month_first=False):
        """Bind the encoder to the registry and reference date for this submission."""
        self.spec = spec
        if bank_id not in allowed_banks:
            raise ValueError("unregistered submission bank")
        self.bank = bank_id
        self.as_of = as_of.isoformat()
        build_key(["bank_id"], {"bank_id": bank_id})
        self.aliases = dict(aliases or {})
        if set(self.aliases.values()) - spec["fields"].keys():
            raise ValueError("mapping targets an unknown field")
        self.month_first = month_first
        self._date = lru_cache(maxsize=1024)(normalize_date)
        self._fields = spec["fields"]
        self._key_fields = frozenset(spec["key"])
        self._required = frozenset(spec["required"])
        self._is_feature = spec["table"] == "feature"
        self._columns = {}

    def _column(self, column):
        """Resolve a source column to (field, kind); kind is None for an unknown field."""
        meta = self._columns.get(column)
        if meta is None:
            field = self.aliases.get(column, column)
            meta = (field, self._fields.get(field))
            if len(self._columns) < _COLUMN_CACHE_LIMIT:
                self._columns[column] = meta
        return meta

    def encode(self, source, *, transaction_dates=None):
        """transaction_dates maps (bank, transaction_id) to source transaction timestamp."""
        if isinstance(source, (bytes, str)):
            try:
                if isinstance(source, bytes):
                    source = source.decode("utf-8")
                source = json.loads(source, parse_float=Decimal, parse_constant=reject_constant)
            except (ValueError, UnicodeDecodeError, RecursionError) as exc:
                raise Quarantine("invalid_json") from exc
        if not isinstance(source, dict):
            raise Quarantine("expected_object")
        # Per-row hot loop: dispatch on exact types first and resolve columns from a cache.
        row, issues = {}, []
        seen = set()
        columns, resolve = self._columns, self._column
        key_fields, required = self._key_fields, self._required
        for column, value in source.items():
            meta = columns.get(column)
            field, kind = meta if meta is not None else resolve(column)
            if kind is None:
                issues.append(("unknown_field", column))
                continue
            if field in seen:
                raise Quarantine("mapping_collision", field)
            seen.add(field)
            if value is None:
                continue
            is_text = type(value) is str or isinstance(value, str)
            if is_text:
                stripped = value.strip()
                if len(stripped) <= _NULL_TOKEN_MAX and stripped.lower() in _NULL_TOKENS:
                    continue
            elif isinstance(value, (dict, list, tuple)):
                raise Quarantine("nested_value", field)
            if kind == "number":
                try:
                    value = number(value)
                except ValueError:
                    issues.append(("invalid_number", field))
                    continue
                limit = _COORDINATE_LIMITS.get(field)
                if limit and abs(value) > limit:
                    issues.append(("invalid_coordinate", field))
                    continue
            elif kind == "date" or kind == "datetime":
                try:
                    if not is_text:
                        raise ValueError("expected date string")
                    value = self._date(value, kind, self.month_first)
                except (ValueError, OverflowError):
                    if field in required:
                        raise Quarantine("invalid_date", field) from None
                    issues.append(("invalid_date", field))
                    continue
                if field in _FUTURE_CHECKED and value > self.as_of:
                    issues.append(("future_date", field))
                    continue
            elif not is_text:
                raise Quarantine("invalid_text", field)
            elif field in key_fields:
                value = stripped
            row[field] = value
        for field in self.spec["required"]:
            if field not in row:
                raise Quarantine("missing_required", field)
        if row["bank_id"] != self.bank:
            raise Quarantine("unexpected_bank", "bank_id")
        try:
            key = build_key(self.spec["key"], row)
        except ValueError as exc:
            raise Quarantine("invalid_identity") from exc
        if self._is_feature:
            related = (transaction_dates or {}).get((self.bank, row["transaction_id"]))
            try:
                if not isinstance(related, str):
                    raise ValueError("missing transaction timestamp")
                expected = self._date(related, "datetime", self.month_first)
            except (ValueError, OverflowError):
                raise Quarantine("missing_transaction_reference") from None
            if row["transaction_date_time"] != expected:
                raise Quarantine("transaction_date_mismatch", "transaction_date_time")
        try:
            value = orjson.dumps(row)
        except orjson.JSONEncodeError as exc:
            raise Quarantine("unencodable_value") from exc
        return Message(key, value, tuple(issues))

    def encode_batch(self, frame: pl.DataFrame, *, transaction_dates=None):
        """Yield one Message or Quarantine per row in source order for a bounded batch."""
        # Project once per chunk. Preserve unknown-column diagnostics for every row.
        known, unknown = [], []
        for column in frame.columns:
            field = self.aliases.get(column, column)
            (known if field in self.spec["fields"] else unknown).append(column)
        unknown_issues = tuple(("unknown_field", name) for name in unknown)
        # Check identity columns with Polars string expressions before row serialization.
        # Alias collisions take the row path so they retain a mapping_collision reason.
        identity_checks = []
        for field in self.spec["key"]:
            sources = [name for name in known if self.aliases.get(name, name) == field]
            if len(sources) == 1 and frame.schema[sources[0]] == pl.String:
                trimmed = pl.col(sources[0]).str.strip_chars()
                missing = trimmed.is_null() | trimmed.str.to_lowercase().is_in(sorted(_NULL_TOKENS))
                identity_checks.append(pl.when(missing).then(pl.lit(field)).otherwise(None))
        if identity_checks:
            missing_fields = frame.select(pl.coalesce(identity_checks)).to_series()
        else:
            missing_fields = (None for _ in range(frame.height))
        rows = frame.select(known).iter_rows(named=True) if known else ({} for _ in range(frame.height))
        for row, missing_field in zip(rows, missing_fields, strict=True):
            if missing_field is not None:
                yield Quarantine("missing_required", missing_field)
                continue
            try:
                message = self.encode(row, transaction_dates=transaction_dates)
            except Quarantine as rejection:
                yield rejection
            else:
                yield Message(message.key, message.value, message.issues + unknown_issues)
