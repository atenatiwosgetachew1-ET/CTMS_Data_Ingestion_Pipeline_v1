"""Build the UTF-8 Kafka key from a generated topic specification."""

_NULL_TOKENS = {"", "n/a", "na", "null", "none", "-", "unknown", "nil"}


def build_key(key_fields, row):
    """Use the contract's ordered identity fields and preserve identifier case."""
    parts = []
    for field in key_fields:
        value = row.get(field)
        if not isinstance(value, str) or value.strip().lower() in _NULL_TOKENS:
            raise ValueError(f"Missing or invalid identity field: {field}")
        part = value.strip()
        if "|" in part:
            raise ValueError(f"Ambiguous key separator in identity field: {field}")
        parts.append(part)
    return "|".join(parts).encode("utf-8")
