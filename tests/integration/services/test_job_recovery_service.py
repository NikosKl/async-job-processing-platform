import logging
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.domain.enums import (
    JobAttemptStatus,
    JobStatus,
    OutboxEventType,
    RepositoryStatus,
)
from app.domain.repository_analysis import (
    RepositoryAnalysisFailure,
    RepositoryAnalysisResult,
)
from app.models import Job, JobAttempt, OutboxMessage, RepositoryAnalysisItem
from app.repositories.job import renew_job_lease
from app.repositories.user import create_user
from app.schemas.jobs import CreateJobRequest, RepositoryBatchAnalysisInput
from app.services.job_execution_service import (
    complete_claimed_job,
    fail_claimed_job,
    save_item_failure_and_update_progress,
    save_item_result_and_update_progress,
    schedule_claimed_job_retry,
)
from app.services.job_recovery_service import (
    recover_expired_job,
    recover_expired_jobs_batch,
    redispatch_stale_queued_job,
    redispatch_stale_queued_jobs_batch,
)
from app.services.job_service import claim_job_for_execution, submit_job


def test_recover_expired_job_schedules_retry(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    expected_next_attempt_at = recovery_time + timedelta(seconds=30)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at == expected_next_attempt_at
    assert job.attempt_count == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.error_type == "WORKER_LOST"
    assert attempt.error_message == "Worker lease expired"
    assert attempt.retryable is True
    assert attempt.finished_at == recovery_time

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert original_message_ids.issubset(message_ids)

    new_messages = [
        message for message in messages if message.id not in original_message_ids
    ]

    assert len(new_messages) == 1

    new_message = new_messages[0]

    assert new_message.event_type == OutboxEventType.PROCESS_JOB
    assert new_message.available_at == expected_next_attempt_at


def test_recover_expired_job_fails_when_attempts_exhausted(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    claimed_job.max_attempts = 1

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.FAILED
    assert job.attempt_count == 1
    assert job.max_attempts == 1
    assert job.finished_at == recovery_time
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.next_attempt_at is None

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.error_type == "WORKER_LOST"
    assert attempt.error_message == "Worker lease expired"
    assert attempt.retryable is True
    assert attempt.finished_at == recovery_time

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


def test_recover_expired_job_accepts_exact_expiry(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=10)
    expected_next_attempt_at = recovery_time + timedelta(seconds=30)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None
    assert claimed_job.lease_expires_at == recovery_time

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at == expected_next_attempt_at
    assert job.attempt_count == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.error_type == "WORKER_LOST"
    assert attempt.error_message == "Worker lease expired"
    assert attempt.retryable is True
    assert attempt.finished_at == recovery_time

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert original_message_ids.issubset(message_ids)

    new_messages = [
        message for message in messages if message.id not in original_message_ids
    ]

    assert len(new_messages) == 1

    new_message = new_messages[0]

    assert new_message.event_type == OutboxEventType.PROCESS_JOB
    assert new_message.available_at == expected_next_attempt_at


def test_recover_expired_job_rejects_healthy_lease(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=9)
    expected_lease_expires_at = claim_time + timedelta(minutes=10)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None
    assert claimed_job.lease_expires_at == expected_lease_expires_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.attempt_count == 1
    assert job.execution_token == execution_token
    assert job.lease_expires_at == expected_lease_expires_at
    assert job.next_attempt_at is None
    assert job.finished_at is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.finished_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


def test_recover_expired_job_rejects_wrong_token(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    expected_lease_expires_at = claim_time + timedelta(minutes=10)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    wrong_token = uuid.uuid4()

    assert execution_token is not None
    assert wrong_token != execution_token
    assert claimed_job.lease_expires_at == expected_lease_expires_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=wrong_token,
        recovery_time=recovery_time,
    )

    assert recovered is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.attempt_count == 1
    assert job.execution_token == execution_token
    assert job.lease_expires_at == expected_lease_expires_at
    assert job.next_attempt_at is None
    assert job.finished_at is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.finished_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


@pytest.mark.parametrize(
    "status",
    [
        pytest.param(JobStatus.QUEUED, id="queued"),
        pytest.param(JobStatus.RETRYING, id="retrying"),
        pytest.param(JobStatus.COMPLETED, id="completed"),
        pytest.param(JobStatus.FAILED, id="failed"),
    ],
)
def test_recover_expired_job_rejects_non_running_job(
    db_session, claimed_job_factory, status
):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    expected_lease_expires_at = claim_time + timedelta(minutes=10)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None
    assert claimed_job.lease_expires_at == expected_lease_expires_at

    claimed_job.status = status
    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == status
    assert job.attempt_count == 1
    assert job.execution_token == execution_token
    assert job.lease_expires_at == expected_lease_expires_at
    assert job.next_attempt_at is None
    assert job.finished_at is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.finished_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


def test_recover_expired_job_rejects_missing_lease(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    claimed_job.lease_expires_at = None
    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.attempt_count == 1
    assert job.execution_token == execution_token
    assert job.lease_expires_at is None
    assert job.next_attempt_at is None
    assert job.finished_at is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.finished_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


def test_recover_expired_job_rejects_missing_job(db_session):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    recovery_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is False

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one_or_none()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert job is None
    assert len(attempts) == 0
    assert len(messages) == 0


def test_recover_expired_job_does_not_recover_twice(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    expected_next_attempt_at = recovery_time + timedelta(seconds=30)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    attempt_id = attempt.id

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    recovered_messages = db_session.scalars(stmt).all()

    recovered_message_ids = {message.id for message in recovered_messages}

    assert original_message_ids.issubset(recovered_message_ids)
    assert len(recovered_message_ids - original_message_ids) == 1

    second_recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert second_recovered is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert job.status == JobStatus.RETRYING
    assert job.attempt_count == 1
    assert job.next_attempt_at == expected_next_attempt_at
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None

    assert len(attempts) == 1

    attempt = attempts[0]

    assert attempt.id == attempt_id
    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.error_type == "WORKER_LOST"
    assert attempt.error_message == "Worker lease expired"
    assert attempt.retryable is True
    assert attempt.finished_at == recovery_time

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == recovered_message_ids


def test_recover_expired_job_preserves_completed_items(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    completed_at = claim_time + timedelta(minutes=2)
    recovery_time = claim_time + timedelta(minutes=11)
    expected_next_attempt_at = recovery_time + timedelta(seconds=30)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi", "Pallets/Flask"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    first_item_id = items[0].id
    second_item_id = items[1].id

    assert execution_token is not None

    analysis_result = RepositoryAnalysisResult(
        owner="fastapi",
        repository="fastapi",
        stars=100,
        forks=20,
        open_issues=5,
    )

    saved = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=first_item_id,
        execution_token=execution_token,
        analysis_result=analysis_result,
        completed_at=completed_at,
        attempt_count=1,
    )

    assert saved is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(
        RepositoryAnalysisItem.id == first_item_id
    )
    first_item = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(
        RepositoryAnalysisItem.id == second_item_id
    )
    second_item = db_session.scalars(stmt).one()

    assert job.progress_completed == 1
    assert job.progress_total == 2
    assert job.attempt_count == 1

    assert first_item.status == RepositoryStatus.SUCCEEDED
    assert second_item.status == RepositoryStatus.PENDING

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(
        RepositoryAnalysisItem.id == first_item_id
    )
    first_item = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(
        RepositoryAnalysisItem.id == second_item_id
    )
    second_item = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.progress_completed == 1
    assert job.progress_total == 2
    assert job.attempt_count == 1
    assert job.next_attempt_at == expected_next_attempt_at
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None

    assert first_item.status == RepositoryStatus.SUCCEEDED
    assert first_item.stars == 100
    assert first_item.forks == 20
    assert first_item.open_issues == 5
    assert first_item.attempt_count == 1
    assert first_item.completed_at == completed_at
    assert first_item.error_type is None
    assert first_item.error_message is None

    assert second_item.status == RepositoryStatus.PENDING
    assert second_item.stars is None
    assert second_item.forks is None
    assert second_item.open_issues is None
    assert second_item.attempt_count == 0
    assert second_item.completed_at is None
    assert second_item.error_type is None
    assert second_item.error_message is None

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.error_type == "WORKER_LOST"
    assert attempt.error_message == "Worker lease expired"
    assert attempt.retryable is True
    assert attempt.finished_at == recovery_time

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert original_message_ids.issubset(message_ids)

    new_messages = [
        message for message in messages if message.id not in original_message_ids
    ]

    assert len(new_messages) == 1

    new_message = new_messages[0]

    assert new_message.event_type == OutboxEventType.PROCESS_JOB
    assert new_message.available_at == expected_next_attempt_at


def test_recover_expired_job_rejects_naive_recovery_time(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    expected_lease_expires_at = claim_time + timedelta(minutes=10)
    recovery_time = datetime(2026, 12, 11, 14, 41)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    with pytest.raises(
        ValueError,
        match="recovery_time must be timezone-aware",
    ):
        recover_expired_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            recovery_time=recovery_time,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.attempt_count == 1
    assert job.execution_token == execution_token
    assert job.lease_expires_at == expected_lease_expires_at
    assert job.next_attempt_at is None
    assert job.finished_at is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.finished_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


@pytest.mark.parametrize(
    ("scenario", "expected_error"),
    [
        pytest.param(
            "missing_attempt",
            "JobAttempt not found",
            id="missing_attempt",
        ),
        pytest.param(
            "non_running_attempt",
            "JobAttempt is not running",
            id="non_running_attempt",
        ),
        pytest.param(
            "mismatched_token",
            "JobAttempt execution token mismatch",
            id="mismatched_token",
        ),
    ],
)
def test_recover_expired_job_rejects_inconsistent_attempt(
    db_session, claimed_job_factory, scenario, expected_error
):
    claim_time = datetime(2026, 12, 11, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    expected_lease_expires_at = claim_time + timedelta(minutes=10)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    attempt_id = attempt.id
    expected_status = JobAttemptStatus.RUNNING
    expected_token = execution_token
    expected_finished_at = None

    if scenario == "missing_attempt":
        db_session.delete(attempt)
    elif scenario == "non_running_attempt":
        expected_status = JobAttemptStatus.SUCCEEDED
        expected_finished_at = claim_time + timedelta(minutes=2)

        attempt.status = expected_status
        attempt.finished_at = expected_finished_at
    elif scenario == "mismatched_token":
        expected_token = uuid.uuid4()
        attempt.execution_token = expected_token

    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    with pytest.raises(RuntimeError, match=expected_error):
        recover_expired_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            recovery_time=recovery_time,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.attempt_count == 1
    assert job.execution_token == execution_token
    assert job.lease_expires_at == expected_lease_expires_at
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.progress_completed == 0
    assert job.progress_total == 1

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    if scenario == "missing_attempt":
        assert len(attempts) == 0
    else:
        assert len(attempts) == 1

        attempt = attempts[0]

        assert attempt.id == attempt_id
        assert attempt.attempt_number == 1
        assert attempt.status == expected_status
        assert attempt.execution_token == expected_token
        assert attempt.finished_at == expected_finished_at
        assert attempt.error_type is None
        assert attempt.error_message is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


def test_recover_expired_jobs_batch_recovers_eligible_jobs(test_session_factory):
    claim_time = datetime(2026, 12, 13, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    expected_next_attempt_at = recovery_time + timedelta(seconds=30)

    execution_tokens = {}

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="batch-recovery@example.com",
            hashed_password="unused-test-password",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        for index in range(3):
            job = submit_job(
                db=db,
                user_id=user.id,
                request=request,
                idempotency_key=f"batch-recovery-{index}",
            )

            claimed_job = claim_job_for_execution(
                db=db,
                job_id=job.id,
                claim_time=claim_time,
                lease_duration=timedelta(minutes=10),
            )

            assert claimed_job is not None
            assert claimed_job.execution_token is not None

            execution_tokens[job.id] = claimed_job.execution_token

        job_ids = list(execution_tokens)

        original_messages = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id.in_(job_ids))
        ).all()

        assert len(original_messages) == 3
        original_message_ids = {message.id for message in original_messages}

    recovered_count = recover_expired_jobs_batch(
        session_factory=test_session_factory,
        recovery_time=recovery_time,
        limit=10,
    )

    assert recovered_count == 3

    with test_session_factory() as db:
        for job_id, execution_token in execution_tokens.items():
            job = db.get(Job, job_id)

            assert job is not None
            assert job.status == JobStatus.RETRYING
            assert job.next_attempt_at == expected_next_attempt_at
            assert job.attempt_count == 1
            assert job.execution_token is None
            assert job.lease_expires_at is None
            assert job.finished_at is None
            assert job.last_error_type == "WORKER_LOST"

            attempt = db.scalars(
                select(JobAttempt).where(JobAttempt.job_id == job_id)
            ).one()

            assert attempt.status == JobAttemptStatus.FAILED
            assert attempt.execution_token == execution_token
            assert attempt.error_type == "WORKER_LOST"
            assert attempt.retryable is True
            assert attempt.finished_at == recovery_time

            messages = db.scalars(
                select(OutboxMessage).where(OutboxMessage.job_id == job_id)
            ).all()

            assert len(messages) == 2

            new_messages = [
                message
                for message in messages
                if message.id not in original_message_ids
            ]

            assert len(new_messages) == 1
            assert new_messages[0].event_type == OutboxEventType.PROCESS_JOB
            assert new_messages[0].available_at == expected_next_attempt_at
            assert new_messages[0].published_at is None


def test_recover_expired_jobs_batch_respects_limit(test_session_factory):
    reference_time = datetime(2026, 12, 13, 14, 30, tzinfo=UTC)
    recovery_time = reference_time + timedelta(minutes=20)
    expected_next_attempt_at = recovery_time + timedelta(seconds=30)

    jobs_by_offset = {}

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="batch-limit@example.com",
            hashed_password="unused-test-password",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        for offset in [2, 0, 1]:
            job = submit_job(
                db=db,
                user_id=user.id,
                request=request,
                idempotency_key=f"batch-limit-{offset}",
            )

            claim_time = reference_time + timedelta(minutes=offset)

            claimed_job = claim_job_for_execution(
                db=db,
                job_id=job.id,
                claim_time=claim_time,
                lease_duration=timedelta(minutes=10),
            )

            assert claimed_job is not None
            assert claimed_job.execution_token is not None

            jobs_by_offset[offset] = (
                job.id,
                claimed_job.execution_token,
                claimed_job.lease_expires_at,
            )

        job_ids = [details[0] for details in jobs_by_offset.values()]

        original_messages = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id.in_(job_ids))
        ).all()

        assert len(original_messages) == 3
        original_message_ids = {message.id for message in original_messages}

    recovered_count = recover_expired_jobs_batch(
        session_factory=test_session_factory,
        recovery_time=recovery_time,
        limit=2,
    )

    assert recovered_count == 2

    with test_session_factory() as db:
        for offset, (job_id, token, expiry) in jobs_by_offset.items():
            job = db.get(Job, job_id)

            assert job is not None
            assert job.attempt_count == 1

            attempt = db.scalars(
                select(JobAttempt).where(JobAttempt.job_id == job_id)
            ).one()

            messages = db.scalars(
                select(OutboxMessage).where(OutboxMessage.job_id == job_id)
            ).all()

            new_messages = [
                message
                for message in messages
                if message.id not in original_message_ids
            ]

            if offset in (0, 1):
                assert job.status == JobStatus.RETRYING
                assert job.next_attempt_at == expected_next_attempt_at
                assert job.execution_token is None
                assert job.lease_expires_at is None

                assert attempt.status == JobAttemptStatus.FAILED
                assert attempt.error_type == "WORKER_LOST"
                assert attempt.finished_at == recovery_time

                assert len(messages) == 2
                assert len(new_messages) == 1
                assert new_messages[0].event_type == OutboxEventType.PROCESS_JOB
                assert new_messages[0].available_at == expected_next_attempt_at
            else:
                assert job.status == JobStatus.RUNNING
                assert job.execution_token == token
                assert job.lease_expires_at == expiry
                assert job.next_attempt_at is None

                assert attempt.status == JobAttemptStatus.RUNNING
                assert attempt.error_type is None
                assert attempt.finished_at is None

                assert len(messages) == 1
                assert len(new_messages) == 0

            assert attempt.execution_token == token
            assert job.finished_at is None


@pytest.mark.parametrize(
    ("status", "lease_minutes"),
    [
        pytest.param(JobStatus.RUNNING, 30, id="healthy-lease"),
        pytest.param(JobStatus.RUNNING, None, id="missing-lease"),
        pytest.param(JobStatus.QUEUED, 10, id="queued"),
        pytest.param(JobStatus.RETRYING, 10, id="retrying"),
        pytest.param(JobStatus.COMPLETED, 10, id="completed"),
        pytest.param(JobStatus.FAILED, 10, id="failed"),
    ],
)
def test_recover_expired_jobs_batch_ignores_ineligible_jobs(
    test_session_factory, status, lease_minutes
):
    claim_time = datetime(2026, 12, 13, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=20)
    ineligible_expiry = (
        claim_time + timedelta(minutes=lease_minutes)
        if lease_minutes is not None
        else None
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="batch-ineligible@example.com",
            hashed_password="unused-test-password",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        job_ids = []

        for index in range(2):
            job = submit_job(
                db=db,
                user_id=user.id,
                request=request,
                idempotency_key=f"batch-ineligible-{index}",
            )

            claimed_job = claim_job_for_execution(
                db=db,
                job_id=job.id,
                claim_time=claim_time,
                lease_duration=timedelta(minutes=10),
            )

            assert claimed_job is not None
            assert claimed_job.execution_token is not None

            job_ids.append(job.id)

        eligible_id, ineligible_id = job_ids
        ineligible_job = db.get(Job, ineligible_id)

        assert ineligible_job is not None
        ineligible_token = ineligible_job.execution_token

        ineligible_job.status = status
        ineligible_job.lease_expires_at = ineligible_expiry
        db.commit()

        original_messages = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id == ineligible_id)
        ).all()

        assert len(original_messages) == 1
        original_message_ids = {message.id for message in original_messages}

    recovered_count = recover_expired_jobs_batch(
        session_factory=test_session_factory,
        recovery_time=recovery_time,
        limit=10,
    )

    assert recovered_count == 1

    with test_session_factory() as db:
        eligible_job = db.get(Job, eligible_id)
        ineligible_job = db.get(Job, ineligible_id)

        assert eligible_job is not None
        assert eligible_job.status == JobStatus.RETRYING

        assert ineligible_job is not None
        assert ineligible_job.status == status
        assert ineligible_job.execution_token == ineligible_token
        assert ineligible_job.lease_expires_at == ineligible_expiry
        assert ineligible_job.attempt_count == 1
        assert ineligible_job.next_attempt_at is None
        assert ineligible_job.finished_at is None
        assert ineligible_job.last_error_type is None
        assert ineligible_job.last_error_message is None

        attempt = db.scalars(
            select(JobAttempt).where(JobAttempt.job_id == ineligible_id)
        ).one()

        assert attempt.status == JobAttemptStatus.RUNNING
        assert attempt.execution_token == ineligible_token
        assert attempt.finished_at is None
        assert attempt.error_type is None
        assert attempt.error_message is None
        assert attempt.retryable is None

        messages = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id == ineligible_id)
        ).all()

        assert {message.id for message in messages} == original_message_ids


def test_recover_expired_jobs_batch_returns_zero_when_empty(test_session_factory):
    recovery_time = datetime(2026, 12, 13, 14, 30, tzinfo=UTC)

    with test_session_factory() as db:
        assert db.scalars(select(Job)).all() == []
        assert db.scalars(select(JobAttempt)).all() == []
        assert db.scalars(select(OutboxMessage)).all() == []

    recovered_count = recover_expired_jobs_batch(
        session_factory=test_session_factory,
        recovery_time=recovery_time,
        limit=10,
    )

    assert recovered_count == 0

    with test_session_factory() as db:
        assert db.scalars(select(Job)).all() == []
        assert db.scalars(select(JobAttempt)).all() == []
        assert db.scalars(select(OutboxMessage)).all() == []


def test_recover_expired_jobs_batch_skips_changed_candidates(
    test_session_factory, monkeypatch
):
    claim_time = datetime(2026, 12, 13, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    extended_expiry = recovery_time + timedelta(minutes=10)

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="batch-changed@example.com",
            hashed_password="unused-test-password",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        job = submit_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="batch-changed",
        )

        claimed_job = claim_job_for_execution(
            db=db,
            job_id=job.id,
            claim_time=claim_time,
            lease_duration=timedelta(minutes=10),
        )

        assert claimed_job is not None
        assert claimed_job.execution_token is not None

        job_id = claimed_job.id
        execution_token = claimed_job.execution_token

        original_messages = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        ).all()

        assert len(original_messages) == 1
        original_message_ids = {message.id for message in original_messages}

    real_recover = recover_expired_job
    recovery_results = []

    def recover_after_lease_change(**kwargs):
        assert kwargs["job_id"] == job_id
        assert kwargs["execution_token"] == execution_token

        with test_session_factory() as db:
            job = db.get(Job, job_id)
            assert job is not None
            job.lease_expires_at = extended_expiry
            db.commit()

        result = real_recover(**kwargs)
        recovery_results.append(result)
        return result

    monkeypatch.setattr(
        "app.services.job_recovery_service.recover_expired_job",
        recover_after_lease_change,
    )

    recovered_count = recover_expired_jobs_batch(
        session_factory=test_session_factory,
        recovery_time=recovery_time,
        limit=10,
    )

    assert recovered_count == 0
    assert recovery_results == [False]

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.RUNNING
        assert job.execution_token == execution_token
        assert job.lease_expires_at == extended_expiry
        assert job.attempt_count == 1
        assert job.next_attempt_at is None
        assert job.finished_at is None
        assert job.last_error_type is None

        attempt = db.scalars(
            select(JobAttempt).where(JobAttempt.job_id == job_id)
        ).one()

        assert attempt.status == JobAttemptStatus.RUNNING
        assert attempt.execution_token == execution_token
        assert attempt.finished_at is None
        assert attempt.error_type is None

        messages = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        ).all()

        assert {message.id for message in messages} == original_message_ids


def test_concurrent_recovery_does_not_duplicate_dispatch(test_session_factory):
    claim_time = datetime(2026, 12, 13, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    expected_next_attempt_at = recovery_time + timedelta(seconds=30)

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="concurrent-recovery@example.com",
            hashed_password="unused-test-password",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        job = submit_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="concurrent-recovery",
        )

        claimed_job = claim_job_for_execution(
            db=db,
            job_id=job.id,
            claim_time=claim_time,
            lease_duration=timedelta(minutes=10),
        )

        assert claimed_job is not None
        assert claimed_job.execution_token is not None

        job_id = claimed_job.id
        execution_token = claimed_job.execution_token

        original_messages = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        ).all()

        assert len(original_messages) == 1
        original_message_ids = {message.id for message in original_messages}

    barrier = Barrier(2)

    def attempt_recovery():
        with test_session_factory() as db:
            db.connection().exec_driver_sql("SET LOCAL lock_timeout = '5s'")
            barrier.wait(timeout=5)

            return recover_expired_job(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
                recovery_time=recovery_time,
            )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(attempt_recovery),
            executor.submit(attempt_recovery),
        ]

        results = [future.result(timeout=15) for future in futures]

    assert sorted(results) == [False, True]

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.RETRYING
        assert job.next_attempt_at == expected_next_attempt_at
        assert job.attempt_count == 1
        assert job.execution_token is None
        assert job.lease_expires_at is None
        assert job.finished_at is None
        assert job.last_error_type == "WORKER_LOST"

        attempts = db.scalars(
            select(JobAttempt).where(JobAttempt.job_id == job_id)
        ).all()

        assert len(attempts) == 1

        attempt = attempts[0]

        assert attempt.status == JobAttemptStatus.FAILED
        assert attempt.execution_token == execution_token
        assert attempt.error_type == "WORKER_LOST"
        assert attempt.retryable is True
        assert attempt.finished_at == recovery_time

        messages = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        ).all()

        assert len(messages) == 2
        assert original_message_ids.issubset({message.id for message in messages})

        new_messages = [
            message for message in messages if message.id not in original_message_ids
        ]

        assert len(new_messages) == 1
        assert new_messages[0].event_type == OutboxEventType.PROCESS_JOB
        assert new_messages[0].available_at == expected_next_attempt_at
        assert new_messages[0].published_at is None


def test_recovered_job_rejects_stale_item_success(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    lease_duration = timedelta(minutes=10)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    item_id = items[0].id
    token_a = claimed_job.execution_token

    assert token_a is not None

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=token_a,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.execution_token is None
    assert job.next_attempt_at is not None

    second_claim_time = job.next_attempt_at

    second_claim = claim_job_for_execution(
        db=db_session,
        job_id=job_id,
        claim_time=second_claim_time,
        lease_duration=lease_duration,
    )

    assert second_claim is not None

    token_b = second_claim.execution_token

    assert token_b is not None
    assert token_b != token_a

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.attempt_count == 2

    original_lease_expiry = job.lease_expires_at

    assert original_lease_expiry == second_claim_time + lease_duration

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    original_message_ids = {message.id for message in messages}

    assert len(original_message_ids) == 2

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert item.status == RepositoryStatus.PENDING
    assert job.progress_completed == 0

    analysis_result = RepositoryAnalysisResult(
        owner=item.owner,
        repository=item.repository_name,
        stars=100,
        forks=20,
        open_issues=5,
    )

    completed_at = second_claim_time + timedelta(minutes=1)

    saved = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=token_a,
        analysis_result=analysis_result,
        completed_at=completed_at,
    )

    assert saved is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    stmt = (
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.attempt_number.asc())
    )
    attempts = db_session.scalars(stmt).all()

    assert len(attempts) == 2

    attempt_a, attempt_b = attempts

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.lease_expires_at == original_lease_expiry
    assert job.attempt_count == 2
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.finished_at is None
    assert job.next_attempt_at is None

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.stars is None
    assert item.forks is None
    assert item.open_issues is None
    assert item.completed_at is None
    assert item.error_type is None
    assert item.error_message is None

    assert attempt_a.attempt_number == 1
    assert attempt_a.execution_token == token_a
    assert attempt_a.status == JobAttemptStatus.FAILED
    assert attempt_a.error_type == "WORKER_LOST"
    assert attempt_a.retryable is True
    assert attempt_a.finished_at == recovery_time

    assert attempt_b.attempt_number == 2
    assert attempt_b.execution_token == token_b
    assert attempt_b.status == JobAttemptStatus.RUNNING
    assert attempt_b.error_type is None
    assert attempt_b.error_message is None
    assert attempt_b.finished_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


def test_recovered_job_rejects_stale_item_failure(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    lease_duration = timedelta(minutes=10)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    item_id = items[0].id
    token_a = claimed_job.execution_token

    assert token_a is not None

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=token_a,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.execution_token is None
    assert job.next_attempt_at is not None

    second_claim_time = job.next_attempt_at

    second_claim = claim_job_for_execution(
        db=db_session,
        job_id=job_id,
        claim_time=second_claim_time,
        lease_duration=lease_duration,
    )

    assert second_claim is not None

    token_b = second_claim.execution_token

    assert token_b is not None
    assert token_b != token_a

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.attempt_count == 2

    original_lease_expiry = job.lease_expires_at

    assert original_lease_expiry == second_claim_time + lease_duration

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    original_message_ids = {message.id for message in messages}

    assert len(original_message_ids) == 2

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert item.status == RepositoryStatus.PENDING
    assert job.progress_completed == 0

    failure = RepositoryAnalysisFailure(
        error_type="GitHubUnavailableError",
        error_message="GitHub is temporarily unavailable",
        attempt_count=3,
    )

    completed_at = second_claim_time + timedelta(minutes=1)

    saved = save_item_failure_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=token_a,
        failure=failure,
        completed_at=completed_at,
    )

    assert saved is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    stmt = (
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.attempt_number.asc())
    )
    attempts = db_session.scalars(stmt).all()

    assert len(attempts) == 2

    attempt_a, attempt_b = attempts

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.lease_expires_at == original_lease_expiry
    assert job.attempt_count == 2
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.finished_at is None
    assert job.next_attempt_at is None

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.stars is None
    assert item.forks is None
    assert item.open_issues is None
    assert item.completed_at is None
    assert item.error_type is None
    assert item.error_message is None

    assert attempt_a.attempt_number == 1
    assert attempt_a.execution_token == token_a
    assert attempt_a.status == JobAttemptStatus.FAILED
    assert attempt_a.error_type == "WORKER_LOST"
    assert attempt_a.retryable is True
    assert attempt_a.finished_at == recovery_time

    assert attempt_b.attempt_number == 2
    assert attempt_b.execution_token == token_b
    assert attempt_b.status == JobAttemptStatus.RUNNING
    assert attempt_b.error_type is None
    assert attempt_b.error_message is None
    assert attempt_b.finished_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    message_ids = {message.id for message in messages}

    assert message_ids == original_message_ids


def test_recovered_job_rejects_stale_completion(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    lease_duration = timedelta(minutes=10)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="stale-completion",
    )

    job_id = claimed_job.id
    item_id = items[0].id
    token_a = claimed_job.execution_token

    assert token_a is not None

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=token_a,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.next_attempt_at is not None

    second_claim_time = job.next_attempt_at

    second_claim = claim_job_for_execution(
        db=db_session,
        job_id=job_id,
        claim_time=second_claim_time,
        lease_duration=lease_duration,
    )

    assert second_claim is not None
    assert second_claim.execution_token is not None

    token_b = second_claim.execution_token
    original_lease_expiry = second_claim.lease_expires_at

    assert token_b is not None
    assert token_b != token_a

    item_completed_at = second_claim_time + timedelta(minutes=1)

    save = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=token_b,
        analysis_result=RepositoryAnalysisResult(
            owner="fastapi",
            repository="fastapi",
            stars=100,
            forks=20,
            open_issues=5,
        ),
        completed_at=item_completed_at,
        attempt_count=1,
    )

    assert save is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)
    item = db_session.get(RepositoryAnalysisItem, item_id)

    assert job is not None
    assert item is not None
    assert job.status == JobStatus.RUNNING
    assert job.progress_completed == job.progress_total == 1
    assert item.status == RepositoryStatus.SUCCEEDED

    original_summary = job.result_summary

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    original_message_ids = {message.id for message in messages}
    assert len(original_message_ids) == 2

    completed = complete_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=token_a,
        completed_at=second_claim_time + timedelta(minutes=2),
    )

    assert completed is False

    db_session.expire_all()
    job = db_session.get(Job, job_id)
    item = db_session.get(RepositoryAnalysisItem, item_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.lease_expires_at == original_lease_expiry
    assert job.attempt_count == 2
    assert job.progress_completed == job.progress_total == 1
    assert job.finished_at is None
    assert job.next_attempt_at is None
    assert job.result_summary == original_summary

    assert item is not None
    assert item.status == RepositoryStatus.SUCCEEDED
    assert item.stars == 100
    assert item.forks == 20
    assert item.open_issues == 5
    assert item.completed_at == item_completed_at
    assert item.attempt_count == 1

    stmt = (
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.attempt_number)
    )

    attempts = db_session.scalars(stmt).all()

    assert len(attempts) == 2
    attempt_a, attempt_b = attempts

    assert attempt_a.execution_token == token_a
    assert attempt_a.status == JobAttemptStatus.FAILED
    assert attempt_a.error_type == "WORKER_LOST"
    assert attempt_a.finished_at == recovery_time

    assert attempt_b.execution_token == token_b
    assert attempt_b.status == JobAttemptStatus.RUNNING
    assert attempt_b.finished_at is None
    assert attempt_b.error_type is None
    assert attempt_b.error_message is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert {message.id for message in messages} == original_message_ids


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param("retry", id="schedule-retry"),
        pytest.param("fail", id="fail-job"),
    ],
)
def test_recovered_job_rejects_stale_error_handling(
    db_session, claimed_job_factory, operation
):
    claim_time = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    lease_duration = timedelta(minutes=10)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="stale-error-handling",
    )

    job_id = claimed_job.id
    item_id = items[0].id
    token_a = claimed_job.execution_token

    assert token_a is not None

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=token_a,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at is not None

    second_claim_time = job.next_attempt_at

    second_claim = claim_job_for_execution(
        db=db_session,
        job_id=job_id,
        claim_time=second_claim_time,
        lease_duration=lease_duration,
    )

    assert second_claim is not None
    assert second_claim.execution_token is not None

    token_b = second_claim.execution_token
    original_lease_expiry = second_claim.lease_expires_at

    assert token_b != token_a

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.attempt_count == 2
    assert job.attempt_count < job.max_attempts
    assert job.progress_completed == 0

    original_summary = job.result_summary

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    original_message_ids = {message.id for message in messages}

    assert len(original_message_ids) == 2

    failed_at = second_claim_time + timedelta(minutes=1)

    if operation == "retry":
        handled = schedule_claimed_job_retry(
            db=db_session,
            job_id=job_id,
            execution_token=token_a,
            error_type="TimeoutError",
            error_message="Database connection timed out",
            failed_at=failed_at,
        )
    else:
        handled = fail_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=token_a,
            error_type="RuntimeError",
            error_message="Unexpected execution error",
            retryable=False,
            failed_at=failed_at,
        )

    assert handled is False

    db_session.expire_all()
    job = db_session.get(Job, job_id)
    item = db_session.get(RepositoryAnalysisItem, item_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.lease_expires_at == original_lease_expiry
    assert job.attempt_count == 2
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.finished_at is None
    assert job.next_attempt_at is None
    assert job.result_summary == original_summary

    assert item is not None
    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.stars is None
    assert item.forks is None
    assert item.open_issues is None
    assert item.completed_at is None
    assert item.error_type is None
    assert item.error_message is None

    stmt = (
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.attempt_number)
    )
    attempts = db_session.scalars(stmt).all()

    assert len(attempts) == 2

    attempt_a, attempt_b = attempts

    assert attempt_a.execution_token == token_a
    assert attempt_a.status == JobAttemptStatus.FAILED
    assert attempt_a.error_type == "WORKER_LOST"
    assert attempt_a.error_message == "Worker lease expired"
    assert attempt_a.retryable is True
    assert attempt_a.finished_at == recovery_time

    assert attempt_b.execution_token == token_b
    assert attempt_b.status == JobAttemptStatus.RUNNING
    assert attempt_b.finished_at is None
    assert attempt_b.error_type is None
    assert attempt_b.error_message is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert {message.id for message in messages} == original_message_ids


def test_recovered_job_rejects_stale_lease_renewal(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    lease_duration = timedelta(minutes=10)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="stale-lease-renewal",
    )

    job_id = claimed_job.id
    item_id = items[0].id
    token_a = claimed_job.execution_token

    assert token_a is not None

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=token_a,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at is not None

    second_claim_time = job.next_attempt_at

    second_claim = claim_job_for_execution(
        db=db_session,
        job_id=job_id,
        claim_time=second_claim_time,
        lease_duration=lease_duration,
    )

    assert second_claim is not None
    assert second_claim.execution_token is not None
    assert second_claim.lease_expires_at is not None

    token_b = second_claim.execution_token
    original_lease_expiry = second_claim.lease_expires_at

    assert token_b != token_a
    assert original_lease_expiry == second_claim_time + lease_duration

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.attempt_count == 2
    assert job.progress_completed == 0

    original_summary = job.result_summary

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    original_message_ids = {message.id for message in messages}

    assert len(original_message_ids) == 2

    current_time = second_claim_time + timedelta(minutes=1)
    new_lease_expiry = current_time + lease_duration

    assert current_time < original_lease_expiry
    assert new_lease_expiry > original_lease_expiry

    renewed = renew_job_lease(
        db=db_session,
        job_id=job_id,
        execution_token=token_a,
        current_time=current_time,
        lease_expires_at=new_lease_expiry,
    )

    assert renewed is False

    db_session.expire_all()
    job = db_session.get(Job, job_id)
    item = db_session.get(RepositoryAnalysisItem, item_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.lease_expires_at == original_lease_expiry
    assert job.attempt_count == 2
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.finished_at is None
    assert job.next_attempt_at is None
    assert job.result_summary == original_summary

    assert item is not None
    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.stars is None
    assert item.forks is None
    assert item.open_issues is None
    assert item.completed_at is None
    assert item.error_type is None
    assert item.error_message is None

    stmt = (
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.attempt_number)
    )
    attempts = db_session.scalars(stmt).all()

    assert len(attempts) == 2

    attempt_a, attempt_b = attempts

    assert attempt_a.execution_token == token_a
    assert attempt_a.status == JobAttemptStatus.FAILED
    assert attempt_a.error_type == "WORKER_LOST"
    assert attempt_a.error_message == "Worker lease expired"
    assert attempt_a.retryable is True
    assert attempt_a.finished_at == recovery_time

    assert attempt_b.execution_token == token_b
    assert attempt_b.status == JobAttemptStatus.RUNNING
    assert attempt_b.finished_at is None
    assert attempt_b.error_type is None
    assert attempt_b.error_message is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert {message.id for message in messages} == original_message_ids


def test_recovered_job_completes_with_new_owner(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)
    lease_duration = timedelta(minutes=10)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="recovered-job-completion",
    )

    job_id = claimed_job.id
    item_id = items[0].id
    token_a = claimed_job.execution_token

    assert token_a is not None

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=token_a,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at is not None

    second_claim_time = job.next_attempt_at

    second_claim = claim_job_for_execution(
        db=db_session,
        job_id=job_id,
        claim_time=second_claim_time,
        lease_duration=lease_duration,
    )

    assert second_claim is not None
    assert second_claim.execution_token is not None

    token_b = second_claim.execution_token

    assert token_b != token_a

    db_session.expire_all()
    job = db_session.get(Job, job_id)
    item = db_session.get(RepositoryAnalysisItem, item_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.attempt_count == 2
    assert job.progress_completed == 0

    assert item is not None
    assert item.status == RepositoryStatus.PENDING

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    original_message_ids = {message.id for message in messages}

    assert len(original_message_ids) == 2

    item_completed_at = second_claim_time + timedelta(minutes=1)
    job_completed_at = second_claim_time + timedelta(minutes=2)

    saved = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=token_b,
        analysis_result=RepositoryAnalysisResult(
            owner="fastapi",
            repository="fastapi",
            stars=100,
            forks=20,
            open_issues=5,
        ),
        completed_at=item_completed_at,
        attempt_count=1,
    )

    assert saved is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)
    item = db_session.get(RepositoryAnalysisItem, item_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == token_b
    assert job.progress_completed == job.progress_total == 1

    assert item is not None
    assert item.status == RepositoryStatus.SUCCEEDED

    completed = complete_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=token_b,
        completed_at=job_completed_at,
    )

    assert completed is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)
    item = db_session.get(RepositoryAnalysisItem, item_id)

    assert job is not None
    assert job.status == JobStatus.COMPLETED
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.attempt_count == 2
    assert job.progress_completed == job.progress_total == 1
    assert job.finished_at == job_completed_at
    assert job.next_attempt_at is None

    assert item is not None
    assert item.status == RepositoryStatus.SUCCEEDED
    assert item.attempt_count == 1
    assert item.stars == 100
    assert item.forks == 20
    assert item.open_issues == 5
    assert item.completed_at == item_completed_at
    assert item.error_type is None
    assert item.error_message is None

    stmt = (
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.attempt_number)
    )
    attempts = db_session.scalars(stmt).all()

    assert len(attempts) == 2

    attempt_a, attempt_b = attempts

    assert attempt_a.attempt_number == 1
    assert attempt_a.execution_token == token_a
    assert attempt_a.status == JobAttemptStatus.FAILED
    assert attempt_a.error_type == "WORKER_LOST"
    assert attempt_a.error_message == "Worker lease expired"
    assert attempt_a.retryable is True
    assert attempt_a.finished_at == recovery_time

    assert attempt_b.attempt_number == 2
    assert attempt_b.execution_token == token_b
    assert attempt_b.status == JobAttemptStatus.SUCCEEDED
    assert attempt_b.error_type is None
    assert attempt_b.error_message is None
    assert attempt_b.finished_at == job_completed_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert {message.id for message in messages} == original_message_ids


def test_redispatch_stale_queued_job_creates_new_dispatch(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=10)
    published_at = current_time - timedelta(minutes=6)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="stale-queued",
    )

    job_id = job.id
    original_created_at = job.created_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message = db_session.scalars(stmt).one()

    original_message_id = original_message.id

    job.queued_at = queued_at
    original_message.available_at = queued_at
    original_message.published_at = published_at
    db_session.commit()

    redispatched = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=stale_threshold,
    )

    assert redispatched is True

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.QUEUED
    assert job.created_at == original_created_at
    assert job.queued_at == queued_at
    assert job.attempt_count == 0
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.started_at is None
    assert job.finished_at is None
    assert job.next_attempt_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == 2

    original_message = next(
        message for message in messages if message.id == original_message_id
    )
    new_message = next(
        message for message in messages if message.id != original_message_id
    )

    assert original_message.available_at == queued_at
    assert original_message.published_at == published_at

    assert new_message.event_type == OutboxEventType.PROCESS_JOB
    assert new_message.available_at == current_time
    assert new_message.published_at is None
    assert new_message.publish_attempts == 0

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert attempts == []

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    item = db_session.scalars(stmt).one()

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.completed_at is None


def test_redispatch_stale_queued_job_rejects_recent_publication(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=2)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="recent-publication",
    )

    job_id = job.id

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message = db_session.scalars(stmt).one()

    original_message_id = original_message.id

    job.queued_at = queued_at
    original_message.available_at = queued_at
    original_message.published_at = published_at
    db_session.commit()

    redispatched = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=stale_threshold,
    )

    assert redispatched is False

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.QUEUED
    assert job.queued_at == queued_at
    assert job.attempt_count == 0
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.started_at is None
    assert job.finished_at is None
    assert job.next_attempt_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == 1

    message = messages[0]

    assert message.id == original_message_id
    assert message.available_at == queued_at
    assert message.published_at == published_at

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert attempts == []

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    item = db_session.scalars(stmt).one()

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.completed_at is None


def test_redispatch_stale_queued_job_accepts_exact_threshold(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    published_at = current_time - stale_threshold
    queued_at = current_time - timedelta(minutes=10)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="exact-threshold",
    )

    job_id = job.id

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message = db_session.scalars(stmt).one()

    original_message_id = original_message.id

    job.queued_at = queued_at
    original_message.available_at = queued_at
    original_message.published_at = published_at
    db_session.commit()

    redispatched = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=stale_threshold,
    )

    assert redispatched is True

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.QUEUED
    assert job.queued_at == queued_at
    assert job.attempt_count == 0
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.started_at is None
    assert job.finished_at is None
    assert job.next_attempt_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == 2

    original_message = next(
        message for message in messages if message.id == original_message_id
    )
    new_message = next(
        message for message in messages if message.id != original_message_id
    )

    assert original_message.available_at == queued_at
    assert original_message.published_at == published_at

    assert new_message.event_type == OutboxEventType.PROCESS_JOB
    assert new_message.available_at == current_time
    assert new_message.published_at is None
    assert new_message.publish_attempts == 0

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert attempts == []

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    item = db_session.scalars(stmt).one()

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.completed_at is None


@pytest.mark.parametrize(
    "available_offset",
    [
        pytest.param(timedelta(minutes=-10), id="due-message"),
        pytest.param(timedelta(minutes=10), id="future-message"),
    ],
)
def test_redispatch_stale_queued_job_rejects_unpublished_message(
    db_session, authenticated_user_factory, available_offset
):
    current_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=10)
    pending_available_at = current_time + available_offset

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="unpublished-message",
    )

    job_id = job.id
    job.queued_at = queued_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message = db_session.scalars(stmt).one()

    original_message.available_at = queued_at
    original_message.published_at = published_at

    pending_message = OutboxMessage(
        job_id=job_id,
        event_type=OutboxEventType.PROCESS_JOB,
        available_at=pending_available_at,
    )

    db_session.add(pending_message)
    db_session.commit()

    original_message_id = original_message.id
    pending_message_id = pending_message.id
    original_message_ids = {original_message_id, pending_message_id}

    redispatched = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=stale_threshold,
    )

    assert redispatched is False

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.QUEUED
    assert job.queued_at == queued_at
    assert job.attempt_count == 0
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.started_at is None
    assert job.finished_at is None
    assert job.next_attempt_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert {message.id for message in messages} == original_message_ids

    messages_by_id = {message.id: message for message in messages}

    assert messages_by_id[original_message_id].published_at == published_at
    assert messages_by_id[pending_message_id].published_at is None
    assert messages_by_id[pending_message_id].available_at == pending_available_at

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert attempts == []

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    item = db_session.scalars(stmt).one()

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.completed_at is None


def test_redispatch_stale_queued_job_does_not_dispatch_twice(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=10)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="repeated-redispatch",
    )

    job_id = job.id
    job.queued_at = queued_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message = db_session.scalars(stmt).one()

    original_message.available_at = queued_at
    original_message.published_at = published_at
    db_session.commit()

    original_message_id = original_message.id

    first_result = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=stale_threshold,
    )

    assert first_result is True

    db_session.expire_all()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == 2

    message_ids_after_first = {message.id for message in messages}

    new_message = next(
        message for message in messages if message.id != original_message_id
    )
    new_message_id = new_message.id

    assert new_message.published_at is None
    assert new_message.available_at == current_time

    second_result = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time + timedelta(minutes=10),
        stale_threshold=stale_threshold,
    )

    assert second_result is False

    db_session.expire_all()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert {message.id for message in messages} == message_ids_after_first

    messages_by_id = {message.id: message for message in messages}

    assert messages_by_id[original_message_id].published_at == published_at
    assert messages_by_id[new_message_id].published_at is None
    assert messages_by_id[new_message_id].available_at == current_time

    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.QUEUED
    assert job.queued_at == queued_at
    assert job.attempt_count == 0
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.started_at is None
    assert job.finished_at is None
    assert job.next_attempt_at is None

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert attempts == []


@pytest.mark.parametrize(
    "status",
    [
        pytest.param(JobStatus.RUNNING, id="running"),
        pytest.param(JobStatus.RETRYING, id="retrying"),
        pytest.param(JobStatus.COMPLETED, id="completed"),
        pytest.param(JobStatus.FAILED, id="failed"),
    ],
)
def test_redispatch_stale_queued_job_rejects_non_queued_job(
    db_session, authenticated_user_factory, status
):
    current_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=10)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="non-queued-redispatch",
    )

    job_id = job.id
    job.status = status
    job.queued_at = queued_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message = db_session.scalars(stmt).one()

    original_message.available_at = queued_at
    original_message.published_at = published_at
    db_session.commit()

    original_message_id = original_message.id

    redispatched = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=stale_threshold,
    )

    assert redispatched is False

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == status
    assert job.queued_at == queued_at
    assert job.attempt_count == 0
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.started_at is None
    assert job.finished_at is None
    assert job.next_attempt_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == 1
    assert messages[0].id == original_message_id
    assert messages[0].available_at == queued_at
    assert messages[0].published_at == published_at

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert attempts == []

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    item = db_session.scalars(stmt).one()

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.completed_at is None


def test_redispatch_stale_queued_job_rejects_missing_job(db_session):
    job_id = uuid.uuid4()
    current_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)

    redispatched = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=timedelta(minutes=5),
    )

    assert redispatched is False

    db_session.expire_all()

    assert db_session.get(Job, job_id) is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert messages == []

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert attempts == []

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    items = db_session.scalars(stmt).all()

    assert items == []


@pytest.mark.parametrize(
    ("current_time", "stale_threshold", "expected_error"),
    [
        pytest.param(
            datetime(2026, 12, 15, 14, 30),
            timedelta(minutes=5),
            "current_time must be timezone-aware",
            id="naive-current-time",
        ),
        pytest.param(
            datetime(2026, 12, 15, 14, 30, tzinfo=UTC),
            timedelta(0),
            "stale_threshold must be greater than 0",
            id="zero-threshold",
        ),
        pytest.param(
            datetime(2026, 12, 15, 14, 30, tzinfo=UTC),
            timedelta(minutes=-1),
            "stale_threshold must be greater than 0",
            id="negative-threshold",
        ),
    ],
)
def test_redispatch_stale_queued_job_rejects_invalid_arguments(
    db_session,
    authenticated_user_factory,
    current_time,
    stale_threshold,
    expected_error,
):
    setup_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)
    queued_at = setup_time - timedelta(minutes=20)
    published_at = setup_time - timedelta(minutes=10)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="invalid-redispatch",
    )

    job_id = job.id
    job.queued_at = queued_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message = db_session.scalars(stmt).one()

    message.available_at = queued_at
    message.published_at = published_at
    db_session.commit()

    original_message_id = message.id

    with pytest.raises(ValueError, match=expected_error):
        redispatch_stale_queued_job(
            db=db_session,
            job_id=job_id,
            current_time=current_time,
            stale_threshold=stale_threshold,
        )

    db_session.expire_all()

    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.QUEUED
    assert job.queued_at == queued_at
    assert job.attempt_count == 0
    assert job.progress_completed == 0
    assert job.progress_total == 1
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.next_attempt_at is None
    assert job.started_at is None
    assert job.finished_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == 1
    assert messages[0].id == original_message_id
    assert messages[0].available_at == queued_at
    assert messages[0].published_at == published_at

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempts = db_session.scalars(stmt).all()

    assert attempts == []


def test_concurrent_redispatch_creates_only_one_message(test_session_factory):
    current_time = datetime(2026, 12, 15, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=10)

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="concurrent-redispatch@example.com",
            hashed_password="unused-test-password",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        job = submit_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="concurrent-redispatch",
        )

        job_id = job.id
        job.queued_at = queued_at

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        original_message = db.scalars(stmt).one()

        original_message.available_at = queued_at
        original_message.published_at = published_at
        db.commit()

        original_message_id = original_message.id

    barrier = Barrier(2)

    def attempt_redispatch():
        with test_session_factory() as db:
            db.connection().exec_driver_sql("SET LOCAL lock_timeout = '5s'")
            barrier.wait(timeout=5)

            return redispatch_stale_queued_job(
                db=db,
                job_id=job_id,
                current_time=current_time,
                stale_threshold=stale_threshold,
            )

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(attempt_redispatch),
            executor.submit(attempt_redispatch),
        ]

        results = [future.result(timeout=15) for future in futures]

    assert sorted(results) == [False, True]

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.QUEUED
        assert job.queued_at == queued_at
        assert job.attempt_count == 0
        assert job.progress_completed == 0
        assert job.progress_total == 1
        assert job.execution_token is None
        assert job.lease_expires_at is None
        assert job.next_attempt_at is None
        assert job.started_at is None
        assert job.finished_at is None

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        messages = db.scalars(stmt).all()

        assert len(messages) == 2

        original_message = next(
            message for message in messages if message.id == original_message_id
        )
        new_message = next(
            message for message in messages if message.id != original_message_id
        )

        assert original_message.available_at == queued_at
        assert original_message.published_at == published_at

        assert new_message.event_type == OutboxEventType.PROCESS_JOB
        assert new_message.available_at == current_time
        assert new_message.published_at is None
        assert new_message.publish_attempts == 0

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempts = db.scalars(stmt).all()

        assert attempts == []

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == job_id
        )
        item = db.scalars(stmt).one()

        assert item.status == RepositoryStatus.PENDING
        assert item.attempt_count == 0
        assert item.completed_at is None


def test_redispatch_stale_queued_jobs_batch_dispatches_eligible_jobs(
    test_session_factory,
):
    current_time = datetime(2026, 12, 16, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=10)

    original_message_ids = {}

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="password123",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        for index in range(3):
            job = submit_job(
                db=db,
                user_id=user.id,
                request=request,
                idempotency_key=f"batch-redispatch-{index}",
            )

            job.queued_at = queued_at

            message = db.scalars(
                select(OutboxMessage).where(OutboxMessage.job_id == job.id)
            ).one()

            message.available_at = queued_at
            message.published_at = published_at

            original_message_ids[job.id] = message.id

        db.commit()

    redispatched_count = redispatch_stale_queued_jobs_batch(
        session_factory=test_session_factory,
        current_time=current_time,
        stale_threshold=stale_threshold,
        limit=10,
    )

    assert redispatched_count == 3

    with test_session_factory() as db:
        for job_id, original_message_id in original_message_ids.items():
            job = db.get(Job, job_id)

            assert job is not None
            assert job.status == JobStatus.QUEUED
            assert job.queued_at == queued_at
            assert job.attempt_count == 0
            assert job.progress_completed == 0
            assert job.progress_total == 1
            assert job.execution_token is None
            assert job.lease_expires_at is None
            assert job.started_at is None
            assert job.finished_at is None
            assert job.next_attempt_at is None

            stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
            messages = db.scalars(stmt).all()

            assert len(messages) == 2

            messages_by_id = {message.id: message for message in messages}

            assert original_message_id in messages_by_id
            assert messages_by_id[original_message_id].published_at == published_at
            assert messages_by_id[original_message_id].available_at == queued_at

            new_messages = [
                message for message in messages if message.id != original_message_id
            ]

            assert len(new_messages) == 1

            new_message = new_messages[0]

            assert new_message.event_type == OutboxEventType.PROCESS_JOB
            assert new_message.available_at == current_time
            assert new_message.published_at is None
            assert new_message.publish_attempts == 0

            stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
            attempts = db.scalars(stmt).all()

            assert attempts == []

            stmt = select(RepositoryAnalysisItem).where(
                RepositoryAnalysisItem.job_id == job_id
            )
            item = db.scalars(stmt).one()

            assert item.status == RepositoryStatus.PENDING
            assert item.attempt_count == 0
            assert item.completed_at is None


def test_redispatch_stale_queued_jobs_batch_respects_limit(test_session_factory):
    current_time = datetime(2026, 12, 16, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)

    jobs_by_age = {}

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="password123",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        for age_minutes in [8, 12, 10]:
            job = submit_job(
                db=db,
                user_id=user.id,
                request=request,
                idempotency_key=f"redispatch-limit-{age_minutes}",
            )

            job.queued_at = queued_at
            published_at = current_time - timedelta(minutes=age_minutes)

            stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
            message = db.scalars(stmt).one()

            message.available_at = queued_at
            message.published_at = published_at

            jobs_by_age[age_minutes] = (
                job.id,
                message.id,
                published_at,
            )

        db.commit()

    redispatched_count = redispatch_stale_queued_jobs_batch(
        session_factory=test_session_factory,
        current_time=current_time,
        stale_threshold=stale_threshold,
        limit=2,
    )

    assert redispatched_count == 2

    with test_session_factory() as db:
        for age_minutes, (
            job_id,
            original_message_id,
            published_at,
        ) in jobs_by_age.items():
            job = db.get(Job, job_id)

            assert job is not None
            assert job.status == JobStatus.QUEUED
            assert job.queued_at == queued_at
            assert job.attempt_count == 0
            assert job.progress_completed == 0
            assert job.progress_total == 1
            assert job.execution_token is None
            assert job.lease_expires_at is None
            assert job.next_attempt_at is None
            assert job.started_at is None
            assert job.finished_at is None

            stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
            messages = db.scalars(stmt).all()

            messages_by_id = {message.id: message for message in messages}

            assert original_message_id in messages_by_id
            assert messages_by_id[original_message_id].published_at == published_at

            new_messages = [
                message for message in messages if message.id != original_message_id
            ]

            if age_minutes in (12, 10):
                assert len(messages) == 2
                assert len(new_messages) == 1
                assert new_messages[0].event_type == OutboxEventType.PROCESS_JOB
                assert new_messages[0].available_at == current_time
                assert new_messages[0].published_at is None
            else:
                assert len(messages) == 1
                assert new_messages == []

            stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
            attempts = db.scalars(stmt).all()

            assert attempts == []


@pytest.mark.parametrize(
    ("status", "publication_age", "available_offset"),
    [
        pytest.param(JobStatus.QUEUED, 2, -20, id="recent-publication"),
        pytest.param(JobStatus.QUEUED, None, -20, id="unpublished-due"),
        pytest.param(JobStatus.QUEUED, None, 10, id="unpublished-future"),
        pytest.param(JobStatus.RUNNING, 20, -20, id="running"),
        pytest.param(JobStatus.RETRYING, 20, -20, id="retrying"),
        pytest.param(JobStatus.COMPLETED, 20, -20, id="completed"),
        pytest.param(JobStatus.FAILED, 20, -20, id="failed"),
    ],
)
def test_redispatch_stale_queued_jobs_batch_ignores_ineligible_jobs(
    test_session_factory, status, publication_age, available_offset
):
    current_time = datetime(2026, 12, 16, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=30)
    ineligible_published_at = (
        current_time - timedelta(minutes=publication_age)
        if publication_age is not None
        else None
    )
    ineligible_available_at = current_time + timedelta(minutes=available_offset)

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="password123",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        job_ids = []

        for index in range(2):
            job = submit_job(
                db=db,
                user_id=user.id,
                request=request,
                idempotency_key=f"redispatch-ineligible-{index}",
            )

            job.queued_at = queued_at

            stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
            message = db.scalars(stmt).one()

            message.available_at = queued_at
            message.published_at = current_time - timedelta(minutes=10)

            if index == 0:
                job.status = status
                message.available_at = ineligible_available_at
                message.published_at = ineligible_published_at
                ineligible_message_id = message.id

            job_ids.append(job.id)

        db.commit()

    ineligible_id, eligible_id = job_ids

    redispatched_count = redispatch_stale_queued_jobs_batch(
        session_factory=test_session_factory,
        current_time=current_time,
        stale_threshold=stale_threshold,
        limit=1,
    )

    assert redispatched_count == 1

    with test_session_factory() as db:
        stmt = select(OutboxMessage).where(
            OutboxMessage.job_id == eligible_id,
            OutboxMessage.published_at.is_(None),
        )
        eligible_messages = db.scalars(stmt).all()

        assert len(eligible_messages) == 1
        assert eligible_messages[0].event_type == OutboxEventType.PROCESS_JOB
        assert eligible_messages[0].available_at == current_time

        job = db.get(Job, ineligible_id)

        assert job is not None
        assert job.status == status
        assert job.queued_at == queued_at
        assert job.attempt_count == 0
        assert job.progress_completed == 0
        assert job.progress_total == 1
        assert job.execution_token is None
        assert job.lease_expires_at is None
        assert job.next_attempt_at is None
        assert job.started_at is None
        assert job.finished_at is None

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == ineligible_id)
        messages = db.scalars(stmt).all()

        assert len(messages) == 1
        assert messages[0].id == ineligible_message_id
        assert messages[0].published_at == ineligible_published_at
        assert messages[0].available_at == ineligible_available_at

        stmt = select(JobAttempt).where(JobAttempt.job_id == ineligible_id)
        attempts = db.scalars(stmt).all()

        assert attempts == []


@pytest.mark.parametrize(
    "change",
    [
        pytest.param("claimed", id="job-claimed"),
        pytest.param("pending-message", id="pending-message-created"),
    ],
)
def test_redispatch_stale_queued_jobs_batch_skips_changed_candidates(
    test_session_factory, monkeypatch, change
):
    current_time = datetime(2026, 12, 16, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=10)

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="password123",
        )

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        job = submit_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="changed-redispatch",
        )

        job_id = job.id
        job.queued_at = queued_at

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        message = db.scalars(stmt).one()

        message.available_at = queued_at
        message.published_at = published_at
        db.commit()

    real_redispatch = redispatch_stale_queued_job
    results = []
    expected = {}

    def redispatch_after_change(**kwargs):
        assert kwargs["job_id"] == job_id

        with test_session_factory() as db:
            if change == "claimed":
                claimed_job = claim_job_for_execution(
                    db=db,
                    job_id=job_id,
                    claim_time=current_time,
                    lease_duration=timedelta(minutes=10),
                )

                assert claimed_job is not None
                assert claimed_job.execution_token is not None

                expected["token"] = claimed_job.execution_token
                expected["lease"] = claimed_job.lease_expires_at
            else:
                db.add(
                    OutboxMessage(
                        job_id=job_id,
                        event_type=OutboxEventType.PROCESS_JOB,
                        available_at=current_time,
                    )
                )
                db.commit()

            changed_messages_stmt = select(OutboxMessage).where(
                OutboxMessage.job_id == job_id
            )
            changed_messages = db.scalars(changed_messages_stmt).all()

            expected["messages"] = {
                message.id: (
                    message.available_at,
                    message.published_at,
                )
                for message in changed_messages
            }

        result = real_redispatch(**kwargs)
        results.append(result)
        return result

    monkeypatch.setattr(
        "app.services.job_recovery_service.redispatch_stale_queued_job",
        redispatch_after_change,
    )

    redispatched_count = redispatch_stale_queued_jobs_batch(
        session_factory=test_session_factory,
        current_time=current_time,
        stale_threshold=stale_threshold,
        limit=10,
    )

    assert redispatched_count == 0
    assert results == [False]

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.queued_at == queued_at
        assert job.progress_completed == 0
        assert job.progress_total == 1
        assert job.finished_at is None
        assert job.next_attempt_at is None

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempts = db.scalars(stmt).all()

        if change == "claimed":
            assert job.status == JobStatus.RUNNING
            assert job.attempt_count == 1
            assert job.execution_token == expected["token"]
            assert job.lease_expires_at == expected["lease"]

            assert len(attempts) == 1
            assert attempts[0].status == JobAttemptStatus.RUNNING
            assert attempts[0].execution_token == expected["token"]
        else:
            assert job.status == JobStatus.QUEUED
            assert job.attempt_count == 0
            assert job.execution_token is None
            assert job.lease_expires_at is None
            assert attempts == []

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        messages = db.scalars(stmt).all()

        assert {
            message.id: (
                message.available_at,
                message.published_at,
            )
            for message in messages
        } == expected["messages"]


@pytest.mark.parametrize(
    ("current_time", "stale_threshold", "limit", "expected_error"),
    [
        pytest.param(
            datetime(2026, 12, 16, 14, 30),
            timedelta(minutes=5),
            10,
            "current_time must be timezone-aware",
            id="naive-current-time",
        ),
        pytest.param(
            datetime(2026, 12, 16, 14, 30, tzinfo=UTC),
            timedelta(0),
            10,
            "stale_threshold must be greater than 0",
            id="zero-threshold",
        ),
        pytest.param(
            datetime(2026, 12, 16, 14, 30, tzinfo=UTC),
            timedelta(minutes=-1),
            10,
            "stale_threshold must be greater than 0",
            id="negative-threshold",
        ),
        pytest.param(
            datetime(2026, 12, 16, 14, 30, tzinfo=UTC),
            timedelta(minutes=5),
            0,
            "limit must be greater than 0",
            id="zero-limit",
        ),
        pytest.param(
            datetime(2026, 12, 16, 14, 30, tzinfo=UTC),
            timedelta(minutes=5),
            -1,
            "limit must be greater than 0",
            id="negative-limit",
        ),
    ],
)
def test_redispatch_stale_queued_jobs_batch_rejects_invalid_arguments(
    current_time, stale_threshold, limit, expected_error
):
    session_factory = MagicMock()

    with pytest.raises(ValueError, match=expected_error):
        redispatch_stale_queued_jobs_batch(
            session_factory=session_factory,
            current_time=current_time,
            stale_threshold=stale_threshold,
            limit=limit,
        )

    session_factory.assert_not_called()


def test_redispatch_stale_queued_jobs_batch_returns_zero_when_empty(
    test_session_factory,
):
    current_time = datetime(2026, 12, 16, 14, 30, tzinfo=UTC)

    with test_session_factory() as db:
        assert db.scalars(select(Job)).all() == []
        assert db.scalars(select(JobAttempt)).all() == []
        assert db.scalars(select(OutboxMessage)).all() == []

    redispatched_count = redispatch_stale_queued_jobs_batch(
        session_factory=test_session_factory,
        current_time=current_time,
        stale_threshold=timedelta(minutes=5),
        limit=10,
    )

    assert redispatched_count == 0

    with test_session_factory() as db:
        assert db.scalars(select(Job)).all() == []
        assert db.scalars(select(JobAttempt)).all() == []
        assert db.scalars(select(OutboxMessage)).all() == []


@pytest.mark.parametrize(
    ("max_attempts", "expected_status"),
    [
        pytest.param(3, JobStatus.RETRYING, id="retry-scheduled"),
        pytest.param(1, JobStatus.FAILED, id="attempts-exhausted"),
    ],
)
def test_recover_expired_job_logs_committed_recovery(
    db_session, claimed_job_factory, caplog, max_attempts, expected_status
):
    claim_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="recovery-log",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    attempt_number = claimed_job.attempt_count

    assert execution_token is not None

    claimed_job.max_attempts = max_attempts
    db_session.commit()

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_recovery_service",
    )
    caplog.clear()

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        recovery_time=recovery_time,
    )

    assert recovered is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == expected_status
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.attempt_count == attempt_number

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_recovery_service"
        and record.getMessage() == "job_lease_expired"
    ]

    assert len(records) == 1

    record = records[0]
    fields = vars(record)

    assert record.levelno == logging.INFO
    assert fields["job_id"] == str(job_id)
    assert fields["execution_token"] == str(execution_token)
    assert fields["attempt_number"] == attempt_number
    assert fields["error_type"] == "WORKER_LOST"
    assert fields["job_status"] == expected_status.value


def test_redispatch_stale_queued_job_logs_committed_dispatch(
    db_session, authenticated_user_factory, caplog
):
    current_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=10)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="redispatch-log",
    )

    job_id = job.id
    job.queued_at = queued_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message = db_session.scalars(stmt).one()

    original_message_id = message.id
    message.available_at = queued_at
    message.published_at = published_at
    db_session.commit()

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_recovery_service",
    )
    caplog.clear()

    redispatched = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=timedelta(minutes=5),
    )

    assert redispatched is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.QUEUED
    assert job.attempt_count == 0

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == 2

    new_messages = [
        message for message in messages if message.id != original_message_id
    ]

    assert len(new_messages) == 1
    assert new_messages[0].event_type == OutboxEventType.PROCESS_JOB
    assert new_messages[0].available_at == current_time
    assert new_messages[0].published_at is None

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_recovery_service"
        and record.getMessage() == "job_redispatched"
    ]

    assert len(records) == 1

    record = records[0]
    fields = vars(record)

    assert record.levelno == logging.INFO
    assert fields["job_id"] == str(job_id)
    assert fields["job_status"] == "QUEUED"


@pytest.mark.parametrize(
    "scenario",
    [
        pytest.param("healthy-lease", id="healthy-lease"),
        pytest.param("wrong-token", id="wrong-token"),
        pytest.param("non-running", id="non-running"),
        pytest.param("already-recovered", id="already-recovered"),
    ],
)
def test_recover_expired_job_does_not_log_rejected_recovery(
    db_session, claimed_job_factory, caplog, scenario
):
    claim_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    recovery_time = claim_time + timedelta(minutes=11)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="rejected-recovery-log",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    supplied_token = execution_token

    if scenario == "healthy-lease":
        recovery_time = claim_time + timedelta(minutes=5)
    elif scenario == "wrong-token":
        supplied_token = uuid.uuid4()
        assert supplied_token != execution_token
    elif scenario == "non-running":
        claimed_job.status = JobStatus.COMPLETED
        db_session.commit()
    else:
        assert (
            recover_expired_job(
                db=db_session,
                job_id=job_id,
                execution_token=execution_token,
                recovery_time=recovery_time,
            )
            is True
        )

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None

    original_state = (
        job.status,
        job.execution_token,
        job.lease_expires_at,
        job.attempt_count,
        job.next_attempt_at,
        job.finished_at,
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message_ids = db_session.scalars(stmt).all()

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_recovery_service",
    )
    caplog.clear()

    recovered = recover_expired_job(
        db=db_session,
        job_id=job_id,
        execution_token=supplied_token,
        recovery_time=recovery_time,
    )

    assert recovered is False

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_recovery_service"
        and record.getMessage() == "job_lease_expired"
    ]

    assert records == []

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert (
        job.status,
        job.execution_token,
        job.lease_expires_at,
        job.attempt_count,
        job.next_attempt_at,
        job.finished_at,
    ) == original_state

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message_ids = db_session.scalars(stmt).all()

    assert message_ids == original_message_ids


@pytest.mark.parametrize(
    "scenario",
    [
        pytest.param("recent-publication", id="recent-publication"),
        pytest.param("unpublished-message", id="unpublished-message"),
        pytest.param("non-queued", id="non-queued"),
        pytest.param("already-redispatched", id="already-redispatched"),
    ],
)
def test_redispatch_stale_queued_job_does_not_log_rejected_dispatch(
    db_session, authenticated_user_factory, caplog, scenario
):
    current_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    queued_at = current_time - timedelta(minutes=20)
    published_at = current_time - timedelta(minutes=10)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="rejected-redispatch-log",
    )

    job_id = job.id
    job.queued_at = queued_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message = db_session.scalars(stmt).one()

    message.available_at = queued_at
    message.published_at = published_at

    if scenario == "recent-publication":
        message.published_at = current_time - timedelta(minutes=1)
    elif scenario == "unpublished-message":
        message.published_at = None
    elif scenario == "non-queued":
        job.status = JobStatus.RUNNING

    db_session.commit()

    if scenario == "already-redispatched":
        assert (
            redispatch_stale_queued_job(
                db=db_session,
                job_id=job_id,
                current_time=current_time,
                stale_threshold=stale_threshold,
            )
            is True
        )

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None

    original_state = (
        job.status,
        job.queued_at,
        job.attempt_count,
        job.progress_completed,
        job.execution_token,
        job.lease_expires_at,
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message_ids = db_session.scalars(stmt).all()

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_recovery_service",
    )
    caplog.clear()

    redispatched = redispatch_stale_queued_job(
        db=db_session,
        job_id=job_id,
        current_time=current_time,
        stale_threshold=stale_threshold,
    )

    assert redispatched is False

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_recovery_service"
        and record.getMessage() == "job_redispatched"
    ]

    assert records == []

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert (
        job.status,
        job.queued_at,
        job.attempt_count,
        job.progress_completed,
        job.execution_token,
        job.lease_expires_at,
    ) == original_state

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message_ids = db_session.scalars(stmt).all()

    assert message_ids == original_message_ids


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param("recover-retry", id="recover-with-retry"),
        pytest.param("recover-fail", id="recover-exhausted"),
        pytest.param("redispatch", id="redispatch"),
    ],
)
def test_recovery_does_not_log_success_when_commit_fails(
    db_session,
    claimed_job_factory,
    authenticated_user_factory,
    caplog,
    operation,
):
    current_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    stale_threshold = timedelta(minutes=5)
    execution_token = None

    if operation == "redispatch":
        user, _ = authenticated_user_factory("user@example.com", "password123")

        request = CreateJobRequest(
            type="repository_batch_analysis",
            input=RepositoryBatchAnalysisInput(
                repositories=["FastApi/FastApi"],
            ),
        )

        job = submit_job(
            db=db_session,
            user_id=user.id,
            request=request,
            idempotency_key="redispatch-commit-error",
        )

        job.queued_at = current_time - timedelta(minutes=20)

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
        message = db_session.scalars(stmt).one()

        message.available_at = job.queued_at
        message.published_at = current_time - timedelta(minutes=10)
    else:
        _, _, job, _ = claimed_job_factory(
            repositories=["FastApi/FastApi"],
            claim_time=current_time - timedelta(minutes=11),
            idempotency_key="recovery-commit-error",
        )

        execution_token = job.execution_token
        assert isinstance(execution_token, uuid.UUID)

        if operation == "recover-fail":
            job.max_attempts = 1

    job_id = job.id
    assert isinstance(job_id, uuid.UUID)
    db_session.commit()

    original_state = (
        job.status,
        job.execution_token,
        job.lease_expires_at,
        job.attempt_count,
        job.next_attempt_at,
        job.finished_at,
    )

    stmt = select(OutboxMessage.id).where(OutboxMessage.job_id == job_id)
    original_message_ids = set(db_session.scalars(stmt).all())

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_recovery_service",
    )
    caplog.clear()

    commit_error = SQLAlchemyError("Commit failed")

    with patch.object(Session, "commit", side_effect=commit_error) as commit_mock:
        with pytest.raises(SQLAlchemyError) as exc_info:
            if operation == "redispatch":
                redispatch_stale_queued_job(
                    db=db_session,
                    job_id=job_id,
                    current_time=current_time,
                    stale_threshold=stale_threshold,
                )
            else:
                assert execution_token is not None

                recover_expired_job(
                    db=db_session,
                    job_id=job_id,
                    execution_token=execution_token,
                    recovery_time=current_time,
                )

    assert exc_info.value is commit_error
    commit_mock.assert_called_once_with()

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_recovery_service"
        and record.getMessage()
        in (
            "job_lease_expired",
            "job_redispatched",
        )
    ]

    assert records == []

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert (
        job.status,
        job.execution_token,
        job.lease_expires_at,
        job.attempt_count,
        job.next_attempt_at,
        job.finished_at,
    ) == original_state

    stmt = select(OutboxMessage.id).where(OutboxMessage.job_id == job_id)
    message_ids = set(db_session.scalars(stmt).all())

    assert message_ids == original_message_ids

    if operation != "redispatch":
        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempt = db_session.scalars(stmt).one()

        assert attempt.status == JobAttemptStatus.RUNNING
        assert attempt.execution_token == execution_token
        assert attempt.finished_at is None
        assert attempt.error_type is None
