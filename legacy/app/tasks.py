import json
import logging
import os
import time
from collections.abc import Iterator
from urllib.parse import urlsplit, urlunsplit

from celery import Celery
from celery.utils.log import get_task_logger
from sqlalchemy import insert, select
from sqlalchemy.orm import Session

from .db import get_session
from .models import Batch, BatchStatus, Event
from .validation import validate_events

DEFAULT_BROKER_URL = "redis://localhost:6379/0"
DEFAULT_INSERT_CHUNK_SIZE = 1000
DEFAULT_MAX_RETRIES = 3
DEFAULT_CONCURRENCY = 2

logger = get_task_logger(__name__)

_LOG_RECORD_ATTRS = set(
    vars(logging.LogRecord("", logging.INFO, "", 0, "", (), None))
)
# Celery adds task_id/task_name to every LogRecord; they must not go to extra.
_RESERVED_LOG_FIELDS = _LOG_RECORD_ATTRS | {"task_id", "task_name"}


def _format_value(value: object) -> str:
    if isinstance(value, str):
        if not value or any(char.isspace() for char in value):
            return json.dumps(value, ensure_ascii=False)
        return value
    return str(value)


def _log_batch(
    event: str,
    *,
    level: int = logging.INFO,
    exc_info: bool = False,
    **fields: object,
) -> None:
    """Emit one structured ``key=value`` line for batch processing.

    ``extra`` keeps the same fields available to JSON log formatters.
    """
    record = {"event": event, **fields}
    message = " ".join(
        f"{key}={_format_value(value)}" for key, value in record.items()
    )
    extra = {
        key: value
        for key, value in record.items()
        if key not in _RESERVED_LOG_FIELDS
    }
    logger.log(level, message, extra=extra, exc_info=exc_info)


def _positive_env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


def _non_negative_env_int(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or raw == "":
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value >= 0 else default


EVENTS_INSERT_CHUNK_SIZE = _positive_env_int(
    "EVENTS_INSERT_CHUNK_SIZE", DEFAULT_INSERT_CHUNK_SIZE
)
CELERY_MAX_RETRIES = _non_negative_env_int(
    "CELERY_MAX_RETRIES", DEFAULT_MAX_RETRIES
)
CELERY_CONCURRENCY = _positive_env_int(
    "CELERY_CONCURRENCY", DEFAULT_CONCURRENCY
)


def _broker_url() -> str:
    return (
        os.getenv("CELERY_BROKER_URL")
        or os.getenv("REDIS_URL")
        or DEFAULT_BROKER_URL
    ).strip()


def _result_backend() -> str:
    explicit = os.getenv("CELERY_RESULT_BACKEND")
    if explicit:
        return explicit.strip()
    # Keep results out of the broker DB (0) by defaulting to Redis DB 1.
    broker = _broker_url()
    parts = urlsplit(broker)
    if parts.scheme in {"redis", "rediss"} and parts.path in {"", "/", "/0"}:
        return urlunsplit(parts._replace(path="/1"))
    return broker


celery = Celery(
    "legacy",
    broker=_broker_url(),
    backend=_result_backend(),
)
celery.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    task_track_started=True,
    task_acks_late=True,
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,
    worker_concurrency=CELERY_CONCURRENCY,
    broker_connection_retry_on_startup=True,
    broker_transport_options={"visibility_timeout": 3600},
    result_expires=3600,
)


def _set_status(batch_id: int, status: str) -> None:
    with get_session() as session:
        batch = session.get(Batch, batch_id, with_for_update=True)
        if batch is None or batch.status == BatchStatus.DONE:
            return
        batch.status = status


def _record_failure(
    batch_id: int,
    *,
    retries: int,
    max_retries: int,
    exc: BaseException,
    task_id: str | None = None,
) -> None:
    """Persist the failure state: failed after the last retry, else processing."""
    terminal = retries >= max_retries
    status = BatchStatus.FAILED if terminal else BatchStatus.PROCESSING
    _log_batch(
        "batch_processing_failed" if terminal else "batch_processing_retry",
        level=logging.ERROR,
        exc_info=True,
        batch_id=batch_id,
        task_id=task_id,
        retries=retries,
        max_retries=max_retries,
        status=status,
        error_type=type(exc).__name__,
        error=str(exc),
    )
    try:
        _set_status(batch_id, status)
    except Exception:
        # Status persistence must not hide the original task failure.
        logger.exception(
            "event=batch_status_persist_failed batch_id=%s status=%s",
            batch_id,
            status,
        )


def _mark_processing(batch_id: int) -> dict | None:
    """Commit the pending -> processing transition in its own transaction.

    The insert work runs in a later transaction, so API clients can observe
    the intermediate status. Returns an early task result for missing or
    already finished batches.
    """
    with get_session() as session:
        batch = session.get(Batch, batch_id, with_for_update=True)
        if batch is None:
            return {"batch_id": batch_id, "status": "not_found"}
        if batch.status == BatchStatus.DONE:
            return {
                "batch_id": batch_id,
                "status": BatchStatus.DONE,
                "events_processed": batch.event_count,
            }
        batch.status = BatchStatus.PROCESSING
    return None


def _chunks(events: list[dict], size: int) -> Iterator[list[dict]]:
    for start in range(0, len(events), size):
        yield events[start : start + size]


def _fetch_batch_events(batch: Batch) -> list[dict]:
    """Return validated events accepted for the batch and not yet persisted."""
    return list(batch.events_payload or [])


def _fetch_stored_events(session: Session, batch_id: int) -> Iterator[Event]:
    """Stream events persisted before events_payload existed."""
    result = session.scalars(
        select(Event)
        .where(Event.batch_id == batch_id)
        .order_by(Event.id)
        .execution_options(yield_per=EVENTS_INSERT_CHUNK_SIZE)
    )
    return iter(result)


def _prepare_event_rows(
    batch_id: int, events: list[dict]
) -> Iterator[list[dict]]:
    """Validate events and build insert-ready rows, chunk by chunk."""
    validated = validate_events(events)
    for chunk in _chunks(validated, EVENTS_INSERT_CHUNK_SIZE):
        yield [
            {
                "batch_id": batch_id,
                "unit_id": event["unit_id"],
                "event_type": event["event_type"],
                "ts": event["ts"],
                "payload": event["payload"],
            }
            for event in chunk
        ]


def _insert_events(session: Session, batch_id: int, events: list[dict]) -> int:
    """Insert events with one multi-row INSERT per batch (1000 rows by default)."""
    inserted = 0
    for index, rows in enumerate(
        _prepare_event_rows(batch_id, events), start=1
    ):
        session.execute(insert(Event).values(rows))
        inserted += len(rows)
        _log_batch(
            "batch_chunk_inserted",
            level=logging.DEBUG,
            batch_id=batch_id,
            chunk_index=index,
            chunk_rows=len(rows),
            inserted_total=inserted,
        )
    return inserted


def _process_stored_events(session: Session, batch_id: int) -> int:
    processed = 0
    for event in _fetch_stored_events(session, batch_id):
        _process_event(event)
        processed += 1
    return processed


def _mark_done(session: Session, batch: Batch) -> None:
    """Move a successfully processed batch to its terminal done state.

    Runs inside the caller's transaction, so ``done`` becomes visible only
    when the event inserts and the ``event_count`` update commit together.
    """
    batch.status = BatchStatus.DONE
    batch.events_payload = None


def _finalize_batch(session: Session, batch: Batch, *, event_count: int) -> None:
    """Apply the batch result inside the caller's transaction.

    Event rows, ``event_count`` and the terminal status are committed
    atomically by the surrounding ``get_session()`` block: a failure at any
    point rolls back the events and leaves the counter untouched.
    """
    batch.event_count = event_count
    _mark_done(session, batch)
    session.flush()


def _process_event(event: Event) -> None:
    if not event.event_type:
        raise ValueError(f"event {event.id} has empty event_type")
    if event.payload is None or not isinstance(event.payload, dict):
        raise ValueError(f"event {event.id} payload must be an object")


@celery.task(
    bind=True,
    name="app.tasks.process_batch",
    autoretry_for=(Exception,),
    retry_backoff=True,
    max_retries=CELERY_MAX_RETRIES,
)
def process_batch(self, batch_id: int) -> dict:
    parsed = int(batch_id)
    task_id = getattr(self.request, "id", None)
    try:
        early = _mark_processing(parsed)
        if early is not None:
            _log_batch(
                "batch_processing_skipped",
                batch_id=parsed,
                task_id=task_id,
                status=early["status"],
            )
            return early

        started = time.perf_counter()
        with get_session() as session:
            # Lock the row so duplicate deliveries cannot insert events twice.
            batch = session.get(Batch, parsed, with_for_update=True)
            if batch is None:
                _log_batch(
                    "batch_processing_skipped",
                    batch_id=parsed,
                    task_id=task_id,
                    status="not_found",
                )
                return {"batch_id": parsed, "status": "not_found"}
            if batch.status == BatchStatus.DONE:
                _log_batch(
                    "batch_processing_skipped",
                    batch_id=parsed,
                    task_id=task_id,
                    status=BatchStatus.DONE,
                    events_processed=batch.event_count,
                )
                return {
                    "batch_id": parsed,
                    "status": BatchStatus.DONE,
                    "events_processed": batch.event_count,
                }

            expected_events = (
                len(batch.events_payload)
                if batch.events_payload is not None
                else batch.event_count
            )
            _log_batch(
                "batch_processing_started",
                batch_id=parsed,
                task_id=task_id,
                events_expected=expected_events,
            )

            if batch.events_payload is not None:
                processed = _insert_events(
                    session, parsed, _fetch_batch_events(batch)
                )
            else:
                processed = _process_stored_events(session, parsed)

            _finalize_batch(session, batch, event_count=processed)
            _log_batch(
                "batch_processing_completed",
                batch_id=parsed,
                task_id=task_id,
                status=BatchStatus.DONE,
                events_processed=processed,
                duration_ms=int((time.perf_counter() - started) * 1000),
            )
            return {
                "batch_id": parsed,
                "status": BatchStatus.DONE,
                "events_processed": processed,
            }
    except Exception as exc:
        retries = int(getattr(self.request, "retries", 0) or 0)
        max_retries = self.max_retries if self.max_retries is not None else 0
        _record_failure(
            parsed,
            retries=retries,
            max_retries=max_retries,
            exc=exc,
            task_id=task_id,
        )
        raise
