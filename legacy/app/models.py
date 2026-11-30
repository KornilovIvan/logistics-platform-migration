from datetime import datetime
from enum import StrEnum

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


class Base(DeclarativeBase):
    pass


class BatchStatus(StrEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    DONE = "done"
    FAILED = "failed"


BATCH_STATUSES = frozenset(status.value for status in BatchStatus)


class Batch(Base):
    __tablename__ = "batches"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'processing', 'done', 'failed')",
            name="batches_status_check",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    carrier_id: Mapped[str] = mapped_column(Text, nullable=False, index=True)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    status: Mapped[str] = mapped_column(
        Text,
        nullable=False,
        default=BatchStatus.PENDING,
        server_default=BatchStatus.PENDING,
        index=True,
    )
    event_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    events_payload: Mapped[list[dict] | None] = mapped_column(
        JSONB,
        nullable=True,
        comment="Validated events awaiting insertion by app.tasks.process_batch",
    )

    events: Mapped[list["Event"]] = relationship(
        back_populates="batch",
        cascade="all, delete-orphan",
    )


class Event(Base):
    __tablename__ = "events"
    __table_args__ = (
        CheckConstraint(
            "jsonb_typeof(payload) = 'object'",
            name="events_payload_check",
        ),
    )

    id: Mapped[int] = mapped_column(BigInteger, primary_key=True, autoincrement=True)
    batch_id: Mapped[int] = mapped_column(
        BigInteger,
        ForeignKey("batches.id"),
        nullable=False,
        index=True,
    )
    unit_id: Mapped[str] = mapped_column(Text, nullable=False)
    event_type: Mapped[str] = mapped_column(Text, nullable=False)
    ts: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    payload: Mapped[dict] = mapped_column(JSONB, nullable=False)

    batch: Mapped["Batch"] = relationship(back_populates="events")
