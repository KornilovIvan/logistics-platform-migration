import logging
from http import HTTPStatus

from flask import Blueprint, Flask, jsonify, request
from sqlalchemy import select

from .batches import (
    QueueUnavailableError,
    create_pending_batch,
    enqueue_process_batch,
    get_batch,
    list_batch_events,
    list_batches,
    list_events,
)
from .db import get_session
from .errors import json_error, register_error_handlers
from .models import BATCH_STATUSES, Batch, Event
from .storage import format_timestamptz, parse_timestamptz
from .validation import (
    MAX_PAGE_LIMIT,
    parse_pagination,
    validate_carrier_id,
    validate_events,
    validate_unit_id,
)

logger = logging.getLogger(__name__)

bp = Blueprint("api", __name__)


def register_routes(app: Flask) -> None:
    app.register_blueprint(bp)
    register_error_handlers(app)


def batch_accepted_response(batch_id: int, status: str):
    response = jsonify({"batch_id": int(batch_id), "status": status})
    response.status_code = HTTPStatus.ACCEPTED
    response.headers["Location"] = f"/api/v1/batches/{int(batch_id)}"
    return response


def batch_status_response(batch: Batch):
    return jsonify(
        {
            "batch_id": batch.id,
            "status": batch.status,
            "carrier_id": batch.carrier_id,
            "event_count": batch.event_count,
            "received_at": format_timestamptz(batch.received_at),
        }
    )


def _parse_id(value: str) -> int | None:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed > 0 else None


def _event_from_validated(body: dict, batch_id: int) -> Event:
    return Event(batch_id=batch_id, **body)


def _serialize_event(event: Event) -> dict:
    return {
        "id": event.id,
        "batch_id": event.batch_id,
        "unit_id": event.unit_id,
        "event_type": event.event_type,
        "ts": format_timestamptz(event.ts),
        "payload": event.payload,
    }


def _serialize_batch(batch: Batch, *, include_events: bool = False) -> dict:
    data = {
        "id": batch.id,
        "carrier_id": batch.carrier_id,
        "status": batch.status,
        "received_at": format_timestamptz(batch.received_at),
        "event_count": batch.event_count,
    }
    if include_events:
        data["events"] = [_serialize_event(event) for event in batch.events]
    return data


def _paginated_json(items: list, *, limit: int, offset: int, has_more: bool, **extra):
    payload = {
        "items": items,
        "limit": limit,
        "offset": offset,
        "has_more": has_more,
        "max_limit": MAX_PAGE_LIMIT,
        **extra,
    }
    return jsonify(payload)


@bp.get("/health")
def health():
    response = jsonify({"status": "ok"})
    response.status_code = HTTPStatus.OK
    response.headers["Cache-Control"] = "no-store"
    return response


@bp.get("/ready")
def ready():
    try:
        with get_session() as session:
            session.execute(select(1))
    except Exception:
        return json_error("database unavailable", HTTPStatus.SERVICE_UNAVAILABLE)
    return jsonify({"status": "ready"})


@bp.post("/api/v1/batches")
def create_batch():
    body = request.get_json(silent=True)
    if not isinstance(body, dict):
        return json_error("JSON object is required", HTTPStatus.BAD_REQUEST)

    try:
        carrier_id = validate_carrier_id(body.get("carrier_id"))
        events_body = validate_events(body.get("events"))
        with get_session() as session:
            batch = create_pending_batch(
                session,
                carrier_id=carrier_id,
                event_count=len(events_body),
            )
            for item in events_body:
                session.add(_event_from_validated(item, batch.id))
            session.flush()
            batch_id = batch.id
            status = batch.status
    except ValueError as exc:
        return json_error(str(exc), HTTPStatus.BAD_REQUEST)

    try:
        enqueue_process_batch(batch_id)
    except QueueUnavailableError:
        logger.error(
            "batch_id=%s stored as pending but was not queued; retry process_batch later",
            batch_id,
        )
    return batch_accepted_response(batch_id, status)


@bp.get("/api/v1/batches")
def list_batches_route():
    carrier_id = request.args.get("carrier_id")
    status = request.args.get("status")
    if status and status not in BATCH_STATUSES:
        return json_error(
            "status must be one of: pending, processing, done, failed",
            HTTPStatus.BAD_REQUEST,
        )
    try:
        limit, offset = parse_pagination(request.args)
    except ValueError as exc:
        return json_error(str(exc), HTTPStatus.BAD_REQUEST)

    with get_session() as session:
        batches, has_more = list_batches(
            session,
            carrier_id=carrier_id or None,
            status=status,
            limit=limit,
            offset=offset,
        )
        return _paginated_json(
            [_serialize_batch(batch) for batch in batches],
            limit=limit,
            offset=offset,
            has_more=has_more,
        )


@bp.get("/api/v1/batches/<batch_id>")
def get_batch_status(batch_id: str):
    parsed = _parse_id(batch_id)
    if parsed is None:
        return json_error("batch_id must be a positive integer", HTTPStatus.BAD_REQUEST)
    with get_session() as session:
        batch = get_batch(session, parsed)
        if batch is None:
            return json_error("batch not found", HTTPStatus.NOT_FOUND)
        return batch_status_response(batch)


@bp.get("/api/v1/batches/<batch_id>/events")
def list_batch_events_route(batch_id: str):
    parsed = _parse_id(batch_id)
    if parsed is None:
        return json_error("batch_id must be a positive integer", HTTPStatus.BAD_REQUEST)
    try:
        limit, offset = parse_pagination(request.args)
    except ValueError as exc:
        return json_error(str(exc), HTTPStatus.BAD_REQUEST)
    with get_session() as session:
        if get_batch(session, parsed) is None:
            return json_error("batch not found", HTTPStatus.NOT_FOUND)
        events, has_more = list_batch_events(
            session, batch_id=parsed, limit=limit, offset=offset
        )
        return _paginated_json(
            [_serialize_event(event) for event in events],
            limit=limit,
            offset=offset,
            has_more=has_more,
        )


@bp.get("/api/v1/events")
def list_unit_events():
    try:
        unit_id = validate_unit_id(request.args.get("unit_id"))
        ts_from = parse_timestamptz(
            request.args.get("from"), field="from", required=False
        )
        ts_to = parse_timestamptz(request.args.get("to"), field="to", required=False)
    except ValueError as exc:
        return json_error(str(exc), HTTPStatus.BAD_REQUEST)
    if ts_from is not None and ts_to is not None and ts_from > ts_to:
        return json_error(
            "from must be less than or equal to to", HTTPStatus.BAD_REQUEST
        )
    try:
        limit, offset = parse_pagination(request.args)
    except ValueError as exc:
        return json_error(str(exc), HTTPStatus.BAD_REQUEST)

    with get_session() as session:
        events, has_more = list_events(
            session,
            unit_id=unit_id,
            ts_from=ts_from,
            ts_to=ts_to,
            limit=limit,
            offset=offset,
        )
        return _paginated_json(
            [_serialize_event(event) for event in events],
            limit=limit,
            offset=offset,
            has_more=has_more,
            unit_id=unit_id,
            **{
                "from": format_timestamptz(ts_from),
                "to": format_timestamptz(ts_to),
            },
        )


@bp.get("/api/v1/events/<event_id>")
def get_event(event_id: str):
    parsed = _parse_id(event_id)
    if parsed is None:
        return json_error("event_id must be a positive integer", HTTPStatus.BAD_REQUEST)
    with get_session() as session:
        event = session.get(Event, parsed)
        if event is None:
            return json_error("event not found", HTTPStatus.NOT_FOUND)
        return jsonify(_serialize_event(event))
