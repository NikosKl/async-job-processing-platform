from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.domain.enums import JobStatus
from app.models import Job, OutboxMessage


@dataclass(frozen=True)
class OperationalMetricsSnapshot:
    pending_outbox_messages: int
    oldest_pending_outbox_age_seconds: float
    expired_running_jobs: int


def collect_operational_metrics(
    db: Session,
    current_time: datetime,
) -> OperationalMetricsSnapshot:

    if current_time.tzinfo is None or current_time.utcoffset() is None:
        raise ValueError("current_time must be timezone-aware")

    stmt = select(
        func.count(OutboxMessage.id), func.min(OutboxMessage.created_at)
    ).where(OutboxMessage.published_at.is_(None))

    pending_outbox_messages, oldest_created_at = db.execute(stmt).one()

    if oldest_created_at is None:
        age = 0.0
    else:
        age = max(0.0, (current_time - oldest_created_at).total_seconds())

    stmt = select(func.count(Job.id)).where(
        Job.status == JobStatus.RUNNING,
        Job.lease_expires_at.is_not(None),
        Job.lease_expires_at <= current_time,
    )

    result = db.execute(stmt).scalar_one()

    expired_running_jobs = result

    return OperationalMetricsSnapshot(
        pending_outbox_messages=pending_outbox_messages,
        oldest_pending_outbox_age_seconds=age,
        expired_running_jobs=expired_running_jobs,
    )
