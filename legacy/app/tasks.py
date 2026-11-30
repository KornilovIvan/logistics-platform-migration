import os
from uuid import UUID

from celery import Celery
from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from .db import get_session
from .models import Batch, Event


def _broker_url() -> str:
    return (
        os.getenv("CELERY_BROKER_URL")
        or os.getenv("REDIS_URL")
        or "redis://localhost:6379/0"
    )


celery = Celery(
    "legacy",
    broker=_broker_url(),
    backend=os.getenv("CELERY_RESULT_BACKEND") or _broker_url(),
)
celery.conf.update(
    task_serializer="json",
    result_serializer="json",
    accept_content=["json"],
    timezone="UTC",
    enable_utc=True,
    task_track_started=True,
    task_acks_late=True,
)


def _load_batch(session: Session, batch_id: UUID) -> Batch | None:
    return session.scalar(
        select(Batch)
        .options(selectinload(Batch.events))
        .where(Batch.id == batch_id)
    )


def _set_status(batch_id: UUID, status: str) -> None:
    with get_session() as session:
        batch = session.get(Batch, batch_id)
        if batch is not None:
            batch.status = status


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
    retry_kwargs={"max_retries": 3},
)
def process_batch(self, batch_id: str) -> dict:
    parsed = UUID(str(batch_id))
    try:
        with get_session() as session:
            batch = _load_batch(session, parsed)
            if batch is None:
                return {"batch_id": str(parsed), "status": "not_found"}
            if batch.status == "completed":
                return {
                    "batch_id": str(parsed),
                    "status": "completed",
                    "events_processed": len(batch.events),
                }

            batch.status = "processing"
            session.flush()

            for event in batch.events:
                _process_event(event)

            batch.status = "completed"
            return {
                "batch_id": str(batch.id),
                "status": "completed",
                "events_processed": len(batch.events),
            }
    except Exception:
        retries = getattr(self.request, "retries", 0)
        max_retries = self.max_retries if self.max_retries is not None else 0
        _set_status(parsed, "failed" if retries >= max_retries else "processing")
        raise
