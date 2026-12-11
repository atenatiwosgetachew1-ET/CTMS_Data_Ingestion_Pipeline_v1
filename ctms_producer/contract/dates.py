"""Normalize contract date formats while retaining the bank's local wall clock."""
from datetime import date, datetime, timedelta, timezone
import re

_CALENDAR = re.compile(
    r"(?P<day>\d{4}-\d{2}-\d{2}|\d{4}/\d{1,2}/\d{1,2}|\d{1,2}[/.-]\d{1,2}[/.-]\d{4}"
    r"|\d{1,2}-[A-Za-z]+-\d{4}|[A-Za-z]+ \d{1,2}, \d{4})"
    r"(?:[T ](?P<h>\d{1,2}):(?P<m>\d{2})(?::(?P<s>\d{2})(?P<frac>\.\d+)?)?"
    r"(?: (?P<ampm>AM|PM))?(?P<zone>Z|[+-]\d{2}:?\d{2})?)?", re.I | re.ASCII)
_MONTHS = "january february march april may june july august september october november december".split()
_MONTH_NUM = {alias: i for i, name in enumerate(_MONTHS, 1) for alias in (name, name[:3])}


def normalize_date(value, kind, month_first=False):
    if not isinstance(value, str):
        raise ValueError("expected date string")
    value = value.strip()
    if re.fullmatch(r"-?(?:[0-9]{10}|[0-9]{13})", value):
        millis = int(value) if len(value.lstrip("-")) == 13 else int(value) * 1000
        instant = datetime(1970, 1, 1, tzinfo=timezone.utc) + timedelta(milliseconds=millis)
        return instant.date().isoformat() if kind == "date" else instant.isoformat().replace("+00:00", "Z")
    if re.fullmatch(r"[0-9]{8}(?:[0-9]{6})?", value):
        parsed = datetime.strptime(value, "%Y%m%d" if len(value) == 8 else "%Y%m%d%H%M%S")
        return parsed.date().isoformat() if kind == "date" else parsed.isoformat()
    match = _CALENDAR.fullmatch(value)
    if not match:
        raise ValueError("unknown date format")
    day = match["day"]
    if day[:4].isdigit():
        y, m, d = map(int, re.split("[-/]", day))
    elif re.search("[a-z]", day, re.I):
        if day[0].isalpha():
            month, d, y = day.replace(",", "").split()
        else:
            d, month, y = day.split("-")
        y, m, d = int(y), _MONTH_NUM.get(month.lower(), 0), int(d)
    else:
        d, m, y = map(int, re.split(r"[./-]", day))
        if month_first:
            d, m = m, d
    iso_day = date(y, m, d).isoformat()
    hour, minute, sec = (int(match[k] or 0) for k in ("h", "m", "s"))
    if match["ampm"]:
        if not 1 <= hour <= 12:
            raise ValueError("invalid 12-hour clock")
        hour = hour % 12 + 12 * (match["ampm"].upper() == "PM")
    zone = (match["zone"] or "").upper()
    if zone and zone != "Z":
        zone = zone.replace(":", "")
        if int(zone[1:3]) > 23 or int(zone[3:]) > 59:
            raise ValueError("invalid UTC offset")
        zone = zone[:3] + ":" + zone[3:]
    clock = datetime(y, m, d, hour, minute, sec)
    return iso_day if kind == "date" else clock.isoformat() + (match["frac"] or "") + zone
