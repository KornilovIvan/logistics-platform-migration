import os
import re
from typing import Any

from .storage import parse_timestamptz, validate_jsonb_object

CARRIER_ID_MAX_LEN = 128
UNIT_ID_MAX_LEN = 128
EVENT_TYPE_MAX_LEN = 128
EVENTS_MAX_COUNT = 10_000
REQUIRED_EVENT_FIELDS = ("unit_id", "event_type", "ts", "payload")


def _env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


MAX_PAGE_LIMIT = _env_int("PAGE_MAX_LIMIT", 200)
DEFAULT_PAGE_LIMIT = min(_env_int("PAGE_DEFAULT_LIMIT", 50), MAX_PAGE_LIMIT)

_ID_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9._:-]{0,127})$")


def _non_empty_id(value: Any, *, field: str, max_len: int) -> str:
    if value is None:
        raise ValueError(f"{field} is required")
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string")
    normalized = value.strip()
    if not normalized:
        raise ValueError(f"{field} must not be empty")
    if len(normalized) > max_len:
        raise ValueError(f"{field} must be at most {max_len} characters")
    if not _ID_RE.fullmatch(normalized):
        raise ValueError(
            f"{field} must start with an alphanumeric character "
            "and may contain letters, digits, '.', '_', ':' and '-'"
        )
    return normalized


def validate_carrier_id(value: Any) -> str:
    return _non_empty_id(value, field="carrier_id", max_len=CARRIER_ID_MAX_LEN)


def validate_unit_id(value: Any) -> str:
    return _non_empty_id(value, field="unit_id", max_len=UNIT_ID_MAX_LEN)


def parse_pagination(
    args: Any,
    *,
    default_limit: int = DEFAULT_PAGE_LIMIT,
    max_limit: int = MAX_PAGE_LIMIT,
) -> tuple[int, int]:
    limit = _parse_page_int(args.get("limit"), field="limit", default=default_limit)
    offset = _parse_page_int(args.get("offset"), field="offset", default=0)
    if limit < 1:
        raise ValueError("limit must be at least 1")
    if limit > max_limit:
        raise ValueError(f"limit must be at most {max_limit}")
    if offset < 0:
        raise ValueError("offset must be at least 0")
    return limit, offset


def _parse_page_int(value: Any, *, field: str, default: int) -> int:
    if value is None or value == "":
        return default
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ValueError(f"{field} must be an integer")
    raw = str(value).strip()
    if not raw.isdigit() and not (raw.startswith("-") and raw[1:].isdigit()):
        raise ValueError(f"{field} must be an integer")
    return int(raw)


def _require_event_fields(value: dict, *, prefix: str) -> None:
    missing = [field for field in REQUIRED_EVENT_FIELDS if field not in value]
    if missing:
        raise ValueError(
            f"{prefix} missing required fields: {', '.join(missing)}"
        )
    extra = value.keys() - set(REQUIRED_EVENT_FIELDS)
    if extra:
        raise ValueError(f"{prefix} has unknown fields: {', '.join(sorted(extra))}")


def validate_event(value: Any, *, index: int) -> dict:
    prefix = f"events[{index}]"
    if not isinstance(value, dict):
        raise ValueError(f"{prefix} must be an object")
    _require_event_fields(value, prefix=prefix)

    try:
        unit_id = _non_empty_id(
            value["unit_id"], field="unit_id", max_len=UNIT_ID_MAX_LEN
        )
        event_type = _non_empty_id(
            value["event_type"], field="event_type", max_len=EVENT_TYPE_MAX_LEN
        )
        ts = parse_timestamptz(value["ts"], field="ts")
        payload = validate_jsonb_object(value["payload"])
    except ValueError as exc:
        raise ValueError(f"{prefix}: {exc}") from exc

    return {
        "unit_id": unit_id,
        "event_type": event_type,
        "ts": ts,
        "payload": payload,
    }


def validate_events(value: Any) -> list[dict]:
    if value is None:
        raise ValueError("events is required")
    if not isinstance(value, list):
        raise ValueError("events must be an array")
    if len(value) == 0:
        raise ValueError("events must not be empty")
    if len(value) > EVENTS_MAX_COUNT:
        raise ValueError(f"events must contain at most {EVENTS_MAX_COUNT} items")
    return [validate_event(item, index=index) for index, item in enumerate(value)]
