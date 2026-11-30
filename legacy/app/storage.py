"""Storage rules for timestamps and JSONB payloads.

Timestamps
----------
- Persist only ``timestamptz`` (never ``timestamp without time zone``).
- Canonical zone is UTC.
- Client timestamps must be RFC3339 date-time with a required offset
  (``Z`` or ``±HH:MM``). Naive values without a zone are rejected.
- ``batches.received_at`` is server ingest time (``now()``), not a client field.
- ``events.ts`` is the carrier event time: required, RFC3339, stored in UTC.
- API output is RFC3339; UTC is serialized as ``...Z``.

JSONB payload
-------------
- ``events.payload`` is ``jsonb NOT NULL``.
- Root type must be a JSON object (``{}``). Arrays, scalars, and JSON null are rejected.
- Store native JSONB, never a serialized string.
- The object is opaque: keys and nested values are kept as received.
- An empty object is allowed.
"""

import re
from datetime import datetime, timezone
from typing import Any

UTC = timezone.utc

# RFC 3339 date-time: full-date "T" partial-time time-offset
_RFC3339_RE = re.compile(
    r"^(?P<year>\d{4})-(?P<month>\d{2})-(?P<day>\d{2})"
    r"[Tt]"
    r"(?P<hour>\d{2}):(?P<minute>\d{2}):(?P<second>\d{2})"
    r"(?P<fraction>\.\d+)?"
    r"(?P<offset>Z|[+-]\d{2}:\d{2})$"
)


def _parse_rfc3339(value: str, *, field: str) -> datetime:
    match = _RFC3339_RE.fullmatch(value)
    if match is None:
        raise ValueError(f"{field} must be RFC3339 (e.g. 2026-01-15T10:00:00Z)")

    offset = match.group("offset")
    if offset != "Z":
        off_hour, off_minute = (int(part) for part in offset[1:].split(":"))
        if off_hour > 23 or off_minute > 59:
            raise ValueError(f"{field} must be RFC3339 (invalid UTC offset)")

    fraction = match.group("fraction") or ""
    iso_offset = "+00:00" if offset == "Z" else offset
    normalized = (
        f"{match.group('year')}-{match.group('month')}-{match.group('day')}"
        f"T{match.group('hour')}:{match.group('minute')}:{match.group('second')}"
        f"{fraction}{iso_offset}"
    )
    try:
        parsed = datetime.fromisoformat(normalized)
    except ValueError as exc:
        raise ValueError(f"{field} must be RFC3339 (invalid date or time)") from exc
    return parsed.astimezone(UTC)


def parse_timestamptz(
    value: Any,
    *,
    field: str = "ts",
    required: bool = True,
) -> datetime | None:
    if value is None or value == "":
        if required:
            raise ValueError(f"{field} is required")
        return None
    if isinstance(value, datetime):
        if value.tzinfo is None:
            raise ValueError(f"{field} must be RFC3339 with a UTC offset")
        return value.astimezone(UTC)
    if not isinstance(value, str):
        raise ValueError(f"{field} must be an RFC3339 string")
    return _parse_rfc3339(value, field=field)


def format_timestamptz(value: datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


def validate_jsonb_object(value: Any, *, field: str = "payload") -> dict:
    if value is None:
        raise ValueError(f"{field} is required")
    if isinstance(value, str):
        raise ValueError(f"{field} must be a JSON object, not a string")
    if not isinstance(value, dict):
        raise ValueError(f"{field} must be a JSON object")
    return value
