import asyncio
import logging
from datetime import UTC, datetime, timedelta
from uuid import UUID

from sqlalchemy.orm import Session

from app.core.config import settings
from app.db.session import DBSession
from app.domain.exceptions import ExecutionOwnershipLost
from app.providers.github import github_client_context
from app.services.job_execution_service import (
    execute_claimed_job_async,
    handle_claimed_job_error,
)
from app.services.job_recovery_service import (
    recover_expired_jobs_batch,
    redispatch_stale_queued_jobs_batch,
)
from app.services.job_service import claim_job_for_execution
from app.services.outbox_publisher import publish_outbox_batch
from app.worker.celery_app import celery_app
from app.worker.heartbeat import run_job_heartbeat

OUTBOX_BATCH_SIZE = 100
LEASE_DURATION = timedelta(minutes=10)

logger = logging.getLogger(__name__)


@celery_app.task(name="run_outbox_publisher_batch")
def run_outbox_publisher_batch():

    db = DBSession()

    cutoff = datetime.now(UTC)

    try:
        publish_outbox_batch(
            db=db,
            cutoff=cutoff,
            limit=OUTBOX_BATCH_SIZE,
        )
    finally:
        db.close()


async def _execute_job_with_github(
    db: Session,
    job_id: UUID,
    execution_token: UUID,
) -> None:
    async with github_client_context(
        token=settings.github_token,
    ) as github_client:
        await execute_claimed_job_async(
            db=db,
            job_id=job_id,
            execution_token=execution_token,
            github_client=github_client,
        )


async def _execute_job_with_heartbeat(
    db: Session,
    job_id: UUID,
    execution_token: UUID,
) -> None:
    execution_task = asyncio.create_task(
        _execute_job_with_github(
            db=db,
            job_id=job_id,
            execution_token=execution_token,
        )
    )
    heartbeat_task = asyncio.create_task(
        run_job_heartbeat(
            job_id=job_id,
            execution_token=execution_token,
            session_factory=DBSession,
            lease_duration=LEASE_DURATION,
            renewal_interval=60.0,
        )
    )

    try:
        await asyncio.wait(
            {execution_task, heartbeat_task},
            return_when=asyncio.FIRST_COMPLETED,
        )

        if execution_task.done():
            await execution_task
            return
        await heartbeat_task
    finally:
        if not execution_task.done():
            execution_task.cancel()
        if not heartbeat_task.done():
            heartbeat_task.cancel()

        await asyncio.gather(execution_task, heartbeat_task, return_exceptions=True)


@celery_app.task(name="process_job")
def process_job(job_id: str) -> None:

    parsed_job_id = UUID(job_id)
    db = DBSession()

    claim_time = datetime.now(UTC)

    try:
        claim = claim_job_for_execution(
            db=db,
            job_id=parsed_job_id,
            claim_time=claim_time,
            lease_duration=LEASE_DURATION,
        )

        if claim is None:
            logger.info("job_claim_skipped", extra={"job_id": str(parsed_job_id)})
            return

        execution_token = claim.execution_token

        if execution_token is None:
            raise RuntimeError("claimed job is missing execution token")

        logger.info(
            "job_claimed",
            extra={
                "job_id": str(parsed_job_id),
                "execution_token": str(execution_token),
                "attempt_number": claim.attempt_count,
            },
        )

        try:
            asyncio.run(
                _execute_job_with_heartbeat(
                    db=db,
                    job_id=parsed_job_id,
                    execution_token=execution_token,
                )
            )
        except ExecutionOwnershipLost:
            return
        except Exception as error:  # noqa: BLE001
            handle_claimed_job_error(
                db=db,
                job_id=parsed_job_id,
                execution_token=execution_token,
                error=error,
                failed_at=datetime.now(UTC),
            )
    finally:
        db.close()


@celery_app.task(name="run_expired_job_recovery_batch")
def run_expired_job_recovery_batch() -> int:
    recovery_time = datetime.now(UTC)

    return recover_expired_jobs_batch(
        session_factory=DBSession, recovery_time=recovery_time, limit=100
    )


@celery_app.task(name="run_stale_queued_job_redispatch_batch")
def run_stale_queued_job_redispatch_batch() -> int:
    current_time = datetime.now(UTC)

    return redispatch_stale_queued_jobs_batch(
        session_factory=DBSession,
        current_time=current_time,
        stale_threshold=timedelta(minutes=5),
        limit=100,
    )
