from datetime import datetime, timezone
from uuid import UUID

from flask import Blueprint, Flask, jsonify, request
from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from .db import get_session
from .models import Batch, Event

bp = Blueprint("api", __name__)


def register_routes(app: Flask) -> None:
    app.register_blueprint(bp)


def _json_error(message: str, status: int):
    return jsonify({"error": message}), status


def _parse_uuid(value: str) -> UUID | None:
    try:
        return UUID(value)
    except (ValueError, TypeError):
        return None


def _parse_occurred_at(value: object) -> datetime | None:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError("occurred_at must be an ISO-8601 string")
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def _event_from_body(body: dict, batch_id: UUID) -> Event:
    event_type = body.get("event_type")
    if not event_type or not isinstance(event_type, str):
        raise ValueError("event_type is required")
    payload = body.get("payload") or {}
    if not isinstance(payload, dict):
        raise ValueError("payload must be an object")
    event = Event(
        batch_id=batch_id,
        event_type=event_type,
        payload=payload,
        occurred_at=_parse_occurred_at(body.get("occurred_at")),
    )
    if body.get("id"):
        parsed_id = _parse_uuid(body["id"])
        if parsed_id is None:
            raise ValueError("id must be a UUID")
        event.id = parsed_id
    return event


def _serialize_event(event: Event) -> dict:
    return {
        "id": str(event.id),
        "batch_id": str(event.batch_id),
        "event_type": event.event_type,
        "payload": event.payload,
        "occurred_at": event.occurred_at.isoformat() if event.occurred_at else None,
        "created_at": event.created_at.isoformat() if event.created_at else None,
    }


def _serialize_batch(batch: Batch, *, include_events: bool = False) -> dict:
    data = {
        "id": str(batch.id),
        "source": batch.source,
        "status": batch.status,
        "created_at": batch.created_at.isoformat() if batch.created_at else None,
        "updated_at": batch.updated_at.isoformat() if batch.updated_at else None,
        "event_count": len(batch.events) if batch.events is not None else 0,
    }
    if include_events:
        data["events"] = [_serialize_event(event) for event in batch.events]
    return data


def _get_batch(session: Session, batch_id: UUID) -> Batch | None:
    return session.scalar(
        select(Batch)
        .options(selectinload(Batch.events))
        .where(Batch.id == batch_id)
    )


@bp.get("/health")
def health():
    return jsonify({"status": "ok"})


@bp.get("/ready")
def ready():
    try:
        with get_session() as session:
            session.execute(select(1))
    except Exception:
        return _json_error("database unavailable", 503)
    return jsonify({"status": "ready"})


@bp.post("/v1/batches")
def create_batch():
    body = request.get_json(silent=True) or {}
    source = body.get("source")
    if not source or not isinstance(source, str):
        return _json_error("source is required", 400)

    events_body = body.get("events") or []
    if not isinstance(events_body, list):
        return _json_error("events must be an array", 400)

    batch_id = _parse_uuid(body["id"]) if body.get("id") else None
    if body.get("id") and batch_id is None:
        return _json_error("id must be a UUID", 400)

    try:
        with get_session() as session:
            batch = Batch(
                source=source,
                status=body.get("status") or "received",
            )
            if batch_id is not None:
                batch.id = batch_id
            session.add(batch)
            session.flush()
            for item in events_body:
                if not isinstance(item, dict):
                    raise ValueError("each event must be an object")
                session.add(_event_from_body(item, batch.id))
            session.flush()
            batch = _get_batch(session, batch.id)
            return jsonify(_serialize_batch(batch, include_events=True)), 201
    except ValueError as exc:
        return _json_error(str(exc), 400)


@bp.get("/v1/batches")
def list_batches():
    limit = min(max(request.args.get("limit", default=50, type=int), 1), 200)
    offset = max(request.args.get("offset", default=0, type=int), 0)
    source = request.args.get("source")
    status = request.args.get("status")

    stmt = (
        select(Batch)
        .options(selectinload(Batch.events))
        .order_by(Batch.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    if source:
        stmt = stmt.where(Batch.source == source)
    if status:
        stmt = stmt.where(Batch.status == status)

    with get_session() as session:
        batches = session.scalars(stmt).all()
        return jsonify(
            {
                "items": [_serialize_batch(batch) for batch in batches],
                "limit": limit,
                "offset": offset,
            }
        )


@bp.get("/v1/batches/<batch_id>")
def get_batch(batch_id: str):
    parsed = _parse_uuid(batch_id)
    if parsed is None:
        return _json_error("batch_id must be a UUID", 400)
    with get_session() as session:
        batch = _get_batch(session, parsed)
        if batch is None:
            return _json_error("batch not found", 404)
        return jsonify(_serialize_batch(batch, include_events=True))


@bp.post("/v1/batches/<batch_id>/events")
def add_events(batch_id: str):
    parsed = _parse_uuid(batch_id)
    if parsed is None:
        return _json_error("batch_id must be a UUID", 400)

    body = request.get_json(silent=True)
    if isinstance(body, list):
        items = body
    elif isinstance(body, dict) and "events" in body:
        items = body.get("events")
    elif isinstance(body, dict):
        items = [body]
    else:
        items = None
    if not isinstance(items, list) or not items:
        return _json_error("events is required", 400)

    try:
        with get_session() as session:
            batch = _get_batch(session, parsed)
            if batch is None:
                return _json_error("batch not found", 404)
            created = []
            for item in items:
                if not isinstance(item, dict):
                    raise ValueError("each event must be an object")
                event = _event_from_body(item, batch.id)
                session.add(event)
                created.append(event)
            session.flush()
            return jsonify({"items": [_serialize_event(event) for event in created]}), 201
    except ValueError as exc:
        return _json_error(str(exc), 400)


@bp.get("/v1/batches/<batch_id>/events")
def list_batch_events(batch_id: str):
    parsed = _parse_uuid(batch_id)
    if parsed is None:
        return _json_error("batch_id must be a UUID", 400)
    with get_session() as session:
        batch = _get_batch(session, parsed)
        if batch is None:
            return _json_error("batch not found", 404)
        return jsonify({"items": [_serialize_event(event) for event in batch.events]})


@bp.get("/v1/events/<event_id>")
def get_event(event_id: str):
    parsed = _parse_uuid(event_id)
    if parsed is None:
        return _json_error("event_id must be a UUID", 400)
    with get_session() as session:
        event = session.get(Event, parsed)
        if event is None:
            return _json_error("event not found", 404)
        return jsonify(_serialize_event(event))
