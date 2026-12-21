import logging
import uuid
from contextlib import aclosing
from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.domain.enums import (
    JobAttemptStatus,
    JobStatus,
    OutboxEventType,
    RepositoryStatus,
)
from app.domain.job_retries import calculate_job_retry_at
from app.domain.repository_analysis import (
    RepositoryAnalysisFailure,
    RepositoryAnalysisItemInput,
    RepositoryAnalysisResult,
    RepositoryAnalysisSuccess,
    classify_repository_activity,
)
from app.models import (
    Job,
    JobAttempt,
    OutboxMessage,
    RepositoryAnalysisItem,
)
from app.repositories.job import increment_job_progress
from app.repositories.repository_analysis_item import (
    persist_failed_item_result,
    persist_successful_item_result,
)
from app.services.job_errors import classify_job_error
from app.services.repository_analysis_handler import (
    RepositoryProvider,
    analyze_repositories_with_retries,
)

logger = logging.getLogger(__name__)


def run_fake_repository_analysis(
    owner: str, repository: str
) -> RepositoryAnalysisResult:

    return RepositoryAnalysisResult(
        owner=owner,
        repository=repository,
        stars=0,
        forks=0,
        open_issues=0,
    )


def save_item_result_and_update_progress(
    db: Session,
    job_id: uuid.UUID,
    item_id: uuid.UUID,
    execution_token: uuid.UUID,
    analysis_result: RepositoryAnalysisResult,
    completed_at: datetime,
    attempt_count: int = 1,
) -> bool:

    if completed_at.tzinfo is None or completed_at.utcoffset() is None:
        raise ValueError("completed_at must be timezone-aware")

    try:
        activity_classification = classify_repository_activity(
            last_push_at=analysis_result.last_push_at,
            reference_time=completed_at,
        )

        result = persist_successful_item_result(
            db=db,
            job_id=job_id,
            item_id=item_id,
            execution_token=execution_token,
            stars=analysis_result.stars,
            forks=analysis_result.forks,
            open_issues=analysis_result.open_issues,
            completed_at=completed_at,
            language=analysis_result.language,
            archived=analysis_result.archived,
            last_push_at=analysis_result.last_push_at,
            activity_classification=activity_classification,
            attempt_count=attempt_count,
        )

        if not result:
            db.rollback()
            return False

        increment_job_progress(db=db, job_id=job_id)
        db.commit()
        return True
    except SQLAlchemyError:
        db.rollback()
        raise


def save_item_failure_and_update_progress(
    db: Session,
    job_id: uuid.UUID,
    item_id: uuid.UUID,
    execution_token: uuid.UUID,
    failure: RepositoryAnalysisFailure,
    completed_at: datetime,
) -> bool:
    if completed_at.tzinfo is None or completed_at.utcoffset() is None:
        raise ValueError("completed_at must be timezone-aware")

    try:
        result = persist_failed_item_result(
            db=db,
            job_id=job_id,
            item_id=item_id,
            execution_token=execution_token,
            error_type=failure.error_type,
            error_message=failure.error_message,
            attempt_count=failure.attempt_count,
            completed_at=completed_at,
        )

        if not result:
            db.rollback()
            return False

        increment_job_progress(db=db, job_id=job_id)
        db.commit()
        return True
    except SQLAlchemyError:
        db.rollback()
        raise


def complete_claimed_job(
    db: Session,
    job_id: uuid.UUID,
    execution_token: uuid.UUID,
    completed_at: datetime,
) -> bool:

    if completed_at.tzinfo is None or completed_at.utcoffset() is None:
        raise ValueError("completed_at must be timezone-aware")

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

        stmt = (
            select(RepositoryAnalysisItem)
            .where(RepositoryAnalysisItem.job_id == job_id)
            .execution_options(populate_existing=True)
        )
        items = db.scalars(stmt).all()

        if not items:
            db.rollback()
            return False

        succeeded = 0
        failed = 0

        for item in items:
            if item.status == RepositoryStatus.PENDING:
                db.rollback()
                return False

            if item.status == RepositoryStatus.SUCCEEDED:
                succeeded += 1
            elif item.status == RepositoryStatus.FAILED:
                failed += 1

        total = len(items)

        stmt = (
            select(JobAttempt)
            .where(
                JobAttempt.job_id == job_id,
                JobAttempt.attempt_number == job.attempt_count,
            )
            .execution_options(populate_existing=True)
        )

        attempt = db.scalars(stmt).one_or_none()

        if attempt is None:
            db.rollback()
            raise RuntimeError("Current JobAttempt is missing")

        if attempt.status != JobAttemptStatus.RUNNING:
            db.rollback()
            raise RuntimeError("Current JobAttempt is not running")

        if attempt.execution_token != execution_token:
            db.rollback()
            raise RuntimeError(
                "Current JobAttempt has inconsistent execution ownership"
            )

        job.status = JobStatus.COMPLETED
        job.finished_at = completed_at
        job.progress_completed = total
        job.result_summary = {"total": total, "succeeded": succeeded, "failed": failed}
        job.execution_token = None
        job.lease_expires_at = None

        attempt.status = JobAttemptStatus.SUCCEEDED
        attempt.finished_at = completed_at

        attempt_number = job.attempt_count

        db.flush()
        db.commit()

        logger.info(
            "job_completed",
            extra={
                "job_id": str(job_id),
                "execution_token": str(execution_token),
                "attempt_number": attempt_number,
                "total_items": total,
                "succeeded_items": succeeded,
                "failed_items": failed,
            },
        )

        return True
    except SQLAlchemyError:
        db.rollback()
        raise


def execute_claimed_job(
    db: Session,
    job_id: uuid.UUID,
    execution_token: uuid.UUID,
) -> bool:
    stmt = (
        select(RepositoryAnalysisItem)
        .where(
            RepositoryAnalysisItem.job_id == job_id,
            RepositoryAnalysisItem.status == RepositoryStatus.PENDING,
        )
        .order_by(RepositoryAnalysisItem.position)
    )
    items = db.scalars(stmt).all()

    for item in items:
        analysis_result = run_fake_repository_analysis(
            owner=item.owner, repository=item.repository_name
        )

        completed_at = datetime.now(UTC)

        result = save_item_result_and_update_progress(
            db=db,
            job_id=job_id,
            item_id=item.id,
            execution_token=execution_token,
            analysis_result=analysis_result,
            completed_at=completed_at,
        )

        if not result:
            return False

    job_completed_at = datetime.now(UTC)

    return complete_claimed_job(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
        completed_at=job_completed_at,
    )


async def execute_claimed_job_async(
    db: Session,
    job_id: uuid.UUID,
    execution_token: uuid.UUID,
    github_client: RepositoryProvider,
) -> bool:
    stmt = (
        select(RepositoryAnalysisItem)
        .where(
            RepositoryAnalysisItem.job_id == job_id,
            RepositoryAnalysisItem.status == RepositoryStatus.PENDING,
        )
        .order_by(RepositoryAnalysisItem.position)
    )
    items = db.scalars(stmt).all()

    analysis_inputs = []

    for item in items:
        analysis_item = RepositoryAnalysisItemInput(
            item_id=item.id,
            owner=item.owner,
            repository=item.repository_name,
        )
        analysis_inputs.append(analysis_item)

    async with aclosing(
        analyze_repositories_with_retries(github_client, analysis_inputs)
    ) as results:
        async for item_id, outcome in results:
            completed_at = datetime.now(UTC)

            if isinstance(outcome, RepositoryAnalysisSuccess):
                saved_item = save_item_result_and_update_progress(
                    db=db,
                    job_id=job_id,
                    item_id=item_id,
                    execution_token=execution_token,
                    analysis_result=outcome.result,
                    completed_at=completed_at,
                    attempt_count=outcome.attempt_count,
                )
            elif isinstance(outcome, RepositoryAnalysisFailure):
                saved_item = save_item_failure_and_update_progress(
                    db=db,
                    job_id=job_id,
                    item_id=item_id,
                    execution_token=execution_token,
                    failure=outcome,
                    completed_at=completed_at,
                )

            if not saved_item:
                return False

    job_completed_at = datetime.now(UTC)

    completed_job = complete_claimed_job(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
        completed_at=job_completed_at,
    )

    return completed_job


def fail_claimed_job(
    db: Session,
    job_id: uuid.UUID,
    execution_token: uuid.UUID,
    error_type: str,
    error_message: str,
    retryable: bool,
    failed_at: datetime,
) -> bool:

    if failed_at.tzinfo is None or failed_at.utcoffset() is None:
        raise ValueError("failed_at must be timezone-aware")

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

        stmt = (
            select(JobAttempt)
            .where(
                JobAttempt.job_id == job_id,
                JobAttempt.attempt_number == job.attempt_count,
            )
            .execution_options(populate_existing=True)
        )

        attempt = db.scalars(stmt).one_or_none()

        if attempt is None:
            raise RuntimeError("JobAttempt not found")

        if attempt.status != JobAttemptStatus.RUNNING:
            raise RuntimeError("JobAttempt is not running")

        if attempt.execution_token != execution_token:
            raise RuntimeError("JobAttempt execution token mismatch")

        attempt.status = JobAttemptStatus.FAILED
        attempt.finished_at = failed_at
        attempt.error_type = error_type[:255]
        attempt.error_message = error_message[:255]
        attempt.retryable = retryable

        job.status = JobStatus.FAILED
        job.finished_at = failed_at
        job.last_error_type = error_type[:255]
        job.last_error_message = error_message[:255]
        job.execution_token = None
        job.lease_expires_at = None
        job.next_attempt_at = None

        attempt_number = job.attempt_count

        db.commit()

        logger.info(
            "job_failed",
            extra={
                "job_id": str(job_id),
                "execution_token": str(execution_token),
                "attempt_number": attempt_number,
                "error_type": error_type[:255],
                "retryable": retryable,
            },
        )

        return True
    except Exception:
        db.rollback()
        raise


def schedule_claimed_job_retry(
    db: Session,
    job_id: uuid.UUID,
    execution_token: uuid.UUID,
    error_type: str,
    error_message: str,
    failed_at: datetime,
) -> bool:

    if failed_at.tzinfo is None or failed_at.utcoffset() is None:
        raise ValueError("failed_at must be timezone-aware")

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
        if execution_token != job.execution_token:
            db.rollback()
            return False

        stmt = (
            select(JobAttempt)
            .where(
                JobAttempt.job_id == job_id,
                JobAttempt.attempt_number == job.attempt_count,
            )
            .execution_options(populate_existing=True)
        )

        attempt = db.scalars(stmt).one_or_none()

        if attempt is None:
            raise RuntimeError("JobAttempt not found")
        if attempt.status != JobAttemptStatus.RUNNING:
            raise RuntimeError("JobAttempt is not running")
        if attempt.execution_token != execution_token:
            raise RuntimeError("JobAttempt execution token mismatch")

        if job.attempt_count >= job.max_attempts:
            db.rollback()
            return False

        next_attempt_at = calculate_job_retry_at(
            attempt_number=job.attempt_count,
            failed_at=failed_at,
        )

        if next_attempt_at is None:
            db.rollback()
            return False

        attempt.status = JobAttemptStatus.FAILED
        attempt.finished_at = failed_at
        attempt.error_type = error_type[:255]
        attempt.error_message = error_message[:255]
        attempt.retryable = True

        job.status = JobStatus.RETRYING
        job.next_attempt_at = next_attempt_at
        job.last_error_type = error_type[:255]
        job.last_error_message = error_message[:255]
        job.execution_token = None
        job.lease_expires_at = None
        job.finished_at = None

        new_outbox_message = OutboxMessage(
            job_id=job_id,
            event_type=OutboxEventType.PROCESS_JOB,
            available_at=next_attempt_at,
        )

        attempt_number = job.attempt_count

        db.add(new_outbox_message)
        db.commit()

        logger.info(
            "job_retry_scheduled",
            extra={
                "job_id": str(job_id),
                "execution_token": str(execution_token),
                "attempt_number": attempt_number,
                "error_type": error_type[:255],
                "next_attempt_at": next_attempt_at.astimezone(UTC).isoformat(),
            },
        )
        return True
    except Exception:
        db.rollback()
        raise


def handle_claimed_job_error(
    db: Session,
    job_id: uuid.UUID,
    execution_token: uuid.UUID,
    error: Exception,
    failed_at: datetime,
) -> bool:

    db.rollback()

    if failed_at.tzinfo is None or failed_at.utcoffset() is None:
        raise ValueError("failed_at must be timezone-aware")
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
        if execution_token != job.execution_token:
            db.rollback()
            return False

        classified_exception = classify_job_error(error)
        retryable = classified_exception == "RETRYABLE"

        if retryable and job.attempt_count < job.max_attempts:
            return schedule_claimed_job_retry(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
                error_type=type(error).__name__,
                error_message=str(error),
                failed_at=failed_at,
            )
        else:
            return fail_claimed_job(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
                error_type=type(error).__name__,
                error_message=str(error),
                retryable=retryable,
                failed_at=failed_at,
            )
    except Exception:
        db.rollback()
        raise
