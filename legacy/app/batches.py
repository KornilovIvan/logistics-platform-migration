import logging
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.orm import Session

from .models import Batch, BatchStatus, Event
from .tasks import process_batch
from .validation import DEFAULT_PAGE_LIMIT, MAX_PAGE_LIMIT

logger = logging.getLogger(__name__)


class QueueUnavailableError(Exception):
    """Celery/Redis did not accept process_batch after the batch was stored."""


def create_pending_batch(
    session: Session,
    *,
    carrier_id: str,
    event_count: int = 0,
    events_payload: list[dict] | None = None,
) -> Batch:
    batch = Batch(
        carrier_id=carrier_id,
        status=BatchStatus.PENDING,
        event_count=event_count,
        events_payload=events_payload,
    )
    session.add(batch)
    session.flush()
    return batch


def get_batch(session: Session, batch_id: int) -> Batch | None:
    return session.get(Batch, batch_id)


def _page(session: Session, stmt, *, limit: int, offset: int):
    if limit > MAX_PAGE_LIMIT:
        raise ValueError(f"limit must be at most {MAX_PAGE_LIMIT}")
    rows = list(session.scalars(stmt.limit(limit + 1).offset(offset)).all())
    return rows[:limit], len(rows) > limit


def list_events(
    session: Session,
    *,
    unit_id: str,
    ts_from: datetime | None = None,
    ts_to: datetime | None = None,
    limit: int = DEFAULT_PAGE_LIMIT,
    offset: int = 0,
) -> tuple[list[Event], bool]:
    stmt = (
        select(Event)
        .where(Event.unit_id == unit_id)
        .order_by(Event.ts.desc(), Event.id.desc())
    )
    if ts_from is not None:
        stmt = stmt.where(Event.ts >= ts_from)
    if ts_to is not None:
        stmt = stmt.where(Event.ts <= ts_to)
    return _page(session, stmt, limit=limit, offset=offset)


def list_batch_events(
    session: Session,
    *,
    batch_id: int,
    limit: int = DEFAULT_PAGE_LIMIT,
    offset: int = 0,
) -> tuple[list[Event], bool]:
    stmt = (
        select(Event)
        .where(Event.batch_id == batch_id)
        .order_by(Event.ts.desc(), Event.id.desc())
    )
    return _page(session, stmt, limit=limit, offset=offset)


def list_batches(
    session: Session,
    *,
    carrier_id: str | None = None,
    status: str | None = None,
    limit: int = DEFAULT_PAGE_LIMIT,
    offset: int = 0,
) -> tuple[list[Batch], bool]:
    stmt = select(Batch).order_by(Batch.received_at.desc(), Batch.id.desc())
    if carrier_id:
        stmt = stmt.where(Batch.carrier_id == carrier_id)
    if status:
        stmt = stmt.where(Batch.status == status)
    return _page(session, stmt, limit=limit, offset=offset)


def enqueue_process_batch(batch_id: int) -> str:
    try:
        result = process_batch.delay(int(batch_id))
        task_id = result.id
    except Exception as exc:
        logger.exception("failed to enqueue process_batch batch_id=%s", batch_id)
        raise QueueUnavailableError(f"batch_id={batch_id}") from exc
    if not task_id:
        logger.error("process_batch returned no task_id batch_id=%s", batch_id)
        raise QueueUnavailableError(f"batch_id={batch_id}")
    logger.info("enqueued process_batch batch_id=%s task_id=%s", batch_id, task_id)
    return task_id
