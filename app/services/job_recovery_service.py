import logging
from datetime import datetime, timedelta
from uuid import UUID

from sqlalchemy import func, not_, select
from sqlalchemy.orm import Session, sessionmaker

from app.domain.enums import JobStatus, OutboxEventType
from app.models import Job, OutboxMessage
from app.services.job_execution_service import (
    fail_claimed_job,
    schedule_claimed_job_retry,
)

logger = logging.getLogger(__name__)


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
        attempt_number = job.attempt_count

        if job.attempt_count < job.max_attempts:
            job_status = JobStatus.RETRYING

            recovered = schedule_claimed_job_retry(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
                error_type=error_type,
                error_message=error_message,
                failed_at=recovery_time,
            )

            if recovered:
                logger.info(
                    "job_lease_expired",
                    extra={
                        "job_id": str(job_id),
                        "execution_token": str(execution_token),
                        "attempt_number": attempt_number,
                        "error_type": error_type,
                        "job_status": job_status,
                    },
                )
            return recovered
        else:
            job_status = JobStatus.FAILED

            failed = fail_claimed_job(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
                error_type=error_type,
                error_message=error_message,
                retryable=True,
                failed_at=recovery_time,
            )

            if failed:
                logger.info(
                    "job_lease_expired",
                    extra={
                        "job_id": str(job_id),
                        "execution_token": str(execution_token),
                        "attempt_number": attempt_number,
                        "error_type": error_type,
                        "job_status": job_status,
                    },
                )
            return failed
    except Exception:
        db.rollback()
        raise


def recover_expired_jobs_batch(
    session_factory: sessionmaker[Session],
    recovery_time: datetime,
    limit: int,
) -> int:

    if limit <= 0:
        raise ValueError("limit must be greater than 0")

    if recovery_time.tzinfo is None or recovery_time.utcoffset() is None:
        raise ValueError("recovery_time must be timezone-aware")

    db = session_factory()

    try:
        stmt = (
            select(Job.id, Job.execution_token)
            .where(
                Job.status == JobStatus.RUNNING,
                Job.lease_expires_at.is_not(None),
                Job.lease_expires_at <= recovery_time,
            )
            .order_by(Job.lease_expires_at.asc(), Job.id.asc())
            .limit(limit)
        )

        candidates = db.execute(stmt).all()
    finally:
        db.close()

    recovered_count = 0

    for job_id, execution_token in candidates:
        db = session_factory()

        try:
            recovered = recover_expired_job(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
                recovery_time=recovery_time,
            )

            if recovered:
                recovered_count += 1
        finally:
            db.close()

    return recovered_count


def redispatch_stale_queued_job(
    db: Session,
    job_id: UUID,
    current_time: datetime,
    stale_threshold: timedelta,
) -> bool:

    if current_time.tzinfo is None or current_time.utcoffset() is None:
        raise ValueError("current_time must be timezone-aware")
    if stale_threshold <= timedelta(0):
        raise ValueError("stale_threshold must be greater than 0")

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
        if job.status != JobStatus.QUEUED:
            db.rollback()
            return False

        stmt = (
            select(OutboxMessage)
            .where(
                OutboxMessage.job_id == job_id,
                OutboxMessage.event_type == OutboxEventType.PROCESS_JOB,
                OutboxMessage.published_at.is_(None),
            )
            .limit(1)
        )

        unpublished_message = db.scalars(stmt).one_or_none()

        if unpublished_message is not None:
            db.rollback()
            return False

        stmt = select(func.max(OutboxMessage.published_at)).where(
            OutboxMessage.job_id == job_id,
            OutboxMessage.event_type == OutboxEventType.PROCESS_JOB,
        )

        latest_published_at = db.scalar(stmt)

        if latest_published_at is not None:
            reference_time = latest_published_at
        else:
            reference_time = job.queued_at

        if reference_time is None:
            db.rollback()
            return False

        if current_time - reference_time < stale_threshold:
            db.rollback()
            return False

        message = OutboxMessage(
            job_id=job_id,
            event_type=OutboxEventType.PROCESS_JOB,
            available_at=current_time,
        )

        db.add(message)
        db.commit()

        logger.info(
            "job_redispatched",
            extra={
                "job_id": str(job_id),
                "job_status": JobStatus.QUEUED,
            },
        )

        return True
    except Exception:
        db.rollback()
        raise


def redispatch_stale_queued_jobs_batch(
    session_factory: sessionmaker[Session],
    current_time: datetime,
    stale_threshold: timedelta,
    limit: int,
) -> int:

    if current_time.tzinfo is None or current_time.utcoffset() is None:
        raise ValueError("current_time must be timezone-aware")
    if stale_threshold <= timedelta(0):
        raise ValueError("stale_threshold must be greater than 0")
    if limit <= 0:
        raise ValueError("limit must be greater than 0")

    cutoff_time = current_time - stale_threshold

    latest_published_at = (
        select(func.max(OutboxMessage.published_at))
        .where(
            OutboxMessage.job_id == Job.id,
            OutboxMessage.event_type == OutboxEventType.PROCESS_JOB,
        )
        .correlate(Job)
        .scalar_subquery()
    )

    reference_time = func.coalesce(
        latest_published_at,
        Job.queued_at,
    )

    has_unpublished_message = (
        select(OutboxMessage.id)
        .where(
            OutboxMessage.job_id == Job.id,
            OutboxMessage.event_type == OutboxEventType.PROCESS_JOB,
            OutboxMessage.published_at.is_(None),
        )
        .correlate(Job)
        .exists()
    )

    stmt = (
        select(Job.id)
        .where(
            Job.status == JobStatus.QUEUED,
            not_(has_unpublished_message),
            reference_time <= cutoff_time,
        )
        .order_by(
            reference_time.asc(),
            Job.id.asc(),
        )
        .limit(limit)
    )

    selection_db = session_factory()

    try:
        job_ids = selection_db.scalars(stmt).all()
    finally:
        selection_db.close()

    redispatched_count = 0

    for job_id in job_ids:
        db = session_factory()

        try:
            redispatched = redispatch_stale_queued_job(
                db=db,
                job_id=job_id,
                current_time=current_time,
                stale_threshold=stale_threshold,
            )

            if redispatched:
                redispatched_count += 1
        finally:
            db.close()

    return redispatched_count
