from datetime import datetime
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.domain.enums import JobStatus
from app.models import Job
from app.services.job_execution_service import (
    fail_claimed_job,
    schedule_claimed_job_retry,
)


def recover_expired_job(
    db: Session,
    job_id: UUID,
    execution_token: UUID,
    recovery_time: datetime,
) -> bool:

    if recovery_time.tzinfo is None or recovery_time.utcoffset() is None:
        raise ValueError("recovery_time must be timezone-aware")

    try:
        stmt = (
            select(Job)
            .where(Job.id == job_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )

        job = db.scalars(stmt).one_or_none()

        if job is None:
            db.rollback()
            return False
        if job.status != JobStatus.RUNNING:
            db.rollback()
            return False
        if job.execution_token != execution_token:
            db.rollback()
            return False
        if job.lease_expires_at is None:
            db.rollback()
            return False
        if job.lease_expires_at > recovery_time:
            db.rollback()
            return False

        error_type = "WORKER_LOST"
        error_message = "Worker lease expired"

        if job.attempt_count < job.max_attempts:
            return schedule_claimed_job_retry(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
                error_type=error_type,
                error_message=error_message,
                failed_at=recovery_time,
            )
        else:
            return fail_claimed_job(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
                error_type=error_type,
                error_message=error_message,
                retryable=True,
                failed_at=recovery_time,
            )

    except Exception:
        db.rollback()
        raise
