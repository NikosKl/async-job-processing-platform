import uuid
from datetime import UTC, datetime, timedelta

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
from app.services.job_execution_service import save_item_result_and_update_progress
from app.services.job_recovery_service import recover_expired_job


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
