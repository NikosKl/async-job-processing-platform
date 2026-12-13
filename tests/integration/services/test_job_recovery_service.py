import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier

import pytest
from sqlalchemy import select

from app.domain.enums import (
    JobAttemptStatus,
    JobStatus,
    OutboxEventType,
    RepositoryStatus,
)
from app.domain.repository_analysis import RepositoryAnalysisResult
from app.models import Job, JobAttempt, OutboxMessage, RepositoryAnalysisItem
from app.repositories.user import create_user
from app.schemas.jobs import CreateJobRequest, RepositoryBatchAnalysisInput
from app.services.job_execution_service import save_item_result_and_update_progress
from app.services.job_recovery_service import (
    recover_expired_job,
    recover_expired_jobs_batch,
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
