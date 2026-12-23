from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.domain.enums import JobStatus, OutboxEventType
from app.models import Job, OutboxMessage
from app.schemas.jobs import CreateJobRequest, RepositoryBatchAnalysisInput
from app.services.job_service import submit_job
from app.services.metrics_service import (
    OperationalMetricsSnapshot,
    collect_operational_metrics,
)


def test_collect_operational_metrics_returns_zeros_when_empty(db_session):
    current_time = datetime(2026, 12, 22, 14, 30, tzinfo=UTC)

    assert db_session.scalars(select(Job)).all() == []
    assert db_session.scalars(select(OutboxMessage)).all() == []

    snapshot = collect_operational_metrics(
        db=db_session,
        current_time=current_time,
    )

    assert snapshot == OperationalMetricsSnapshot(
        pending_outbox_messages=0,
        oldest_pending_outbox_age_seconds=0.0,
        expired_running_jobs=0,
    )

    assert type(snapshot.pending_outbox_messages) is int
    assert type(snapshot.oldest_pending_outbox_age_seconds) is float
    assert type(snapshot.expired_running_jobs) is int


def test_collect_operational_metrics_counts_unpublished_messages(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 22, 14, 30, tzinfo=UTC)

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
        idempotency_key="metrics-outbox",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    due_message = db_session.scalars(stmt).one()

    due_message.created_at = current_time - timedelta(minutes=10)
    due_message.available_at = current_time - timedelta(minutes=5)

    future_message = OutboxMessage(
        job_id=job.id,
        event_type=OutboxEventType.PROCESS_JOB,
        created_at=current_time - timedelta(minutes=2),
        available_at=current_time + timedelta(minutes=10),
    )

    published_message = OutboxMessage(
        job_id=job.id,
        event_type=OutboxEventType.PROCESS_JOB,
        created_at=current_time - timedelta(hours=1),
        available_at=current_time - timedelta(minutes=50),
        published_at=current_time - timedelta(minutes=40),
    )

    db_session.add_all([future_message, published_message])
    db_session.commit()

    snapshot = collect_operational_metrics(
        db=db_session,
        current_time=current_time,
    )

    assert snapshot.pending_outbox_messages == 2
    assert snapshot.oldest_pending_outbox_age_seconds == 600.0
    assert snapshot.expired_running_jobs == 0


def test_collect_operational_metrics_uses_creation_time_for_oldest_age(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 22, 14, 30, tzinfo=UTC)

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
        idempotency_key="metrics-age",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    oldest_message = db_session.scalars(stmt).one()

    oldest_message.created_at = current_time - timedelta(minutes=20)
    oldest_message.available_at = current_time - timedelta(minutes=1)

    newer_message = OutboxMessage(
        job_id=job.id,
        event_type=OutboxEventType.PROCESS_JOB,
        created_at=current_time - timedelta(minutes=10),
        available_at=current_time - timedelta(minutes=9),
    )

    db_session.add(newer_message)
    db_session.commit()

    snapshot = collect_operational_metrics(
        db=db_session,
        current_time=current_time,
    )

    assert snapshot.pending_outbox_messages == 2
    assert snapshot.oldest_pending_outbox_age_seconds == 1200.0
    assert snapshot.expired_running_jobs == 0


def test_collect_operational_metrics_clamps_future_creation_age_to_zero(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 22, 14, 30, tzinfo=UTC)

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
        idempotency_key="metrics-future-age",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    message = db_session.scalars(stmt).one()

    message.created_at = current_time + timedelta(minutes=5)
    message.available_at = current_time + timedelta(minutes=10)
    db_session.commit()

    snapshot = collect_operational_metrics(
        db=db_session,
        current_time=current_time,
    )

    assert snapshot.pending_outbox_messages == 1
    assert snapshot.oldest_pending_outbox_age_seconds == 0.0
    assert snapshot.expired_running_jobs == 0


def test_collect_operational_metrics_counts_only_expired_running_jobs(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 22, 14, 30, tzinfo=UTC)
    created_at = current_time - timedelta(minutes=20)

    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    scenarios = [
        (JobStatus.RUNNING, current_time - timedelta(seconds=1)),
        (JobStatus.RUNNING, current_time),
        (JobStatus.RUNNING, current_time + timedelta(seconds=1)),
        (JobStatus.RUNNING, None),
        (JobStatus.QUEUED, current_time - timedelta(minutes=1)),
        (JobStatus.RETRYING, current_time - timedelta(minutes=1)),
        (JobStatus.COMPLETED, current_time - timedelta(minutes=1)),
        (JobStatus.FAILED, current_time - timedelta(minutes=1)),
    ]

    for index, (status, lease_expiry) in enumerate(scenarios):
        job = submit_job(
            db=db_session,
            user_id=user.id,
            request=request,
            idempotency_key=f"metrics-lease-{index}",
        )

        job.status = status
        job.lease_expires_at = lease_expiry

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
        message = db_session.scalars(stmt).one()

        message.created_at = created_at
        message.available_at = created_at

    db_session.commit()

    snapshot = collect_operational_metrics(
        db=db_session,
        current_time=current_time,
    )

    assert snapshot.expired_running_jobs == 2
    assert snapshot.pending_outbox_messages == len(scenarios)
    assert snapshot.oldest_pending_outbox_age_seconds == 1200.0


def test_collect_operational_metrics_rejects_naive_current_time():
    db = MagicMock(spec=Session)
    current_time = datetime(2026, 12, 22, 14, 30)

    with pytest.raises(
        ValueError,
        match="current_time must be timezone-aware",
    ):
        collect_operational_metrics(
            db=db,
            current_time=current_time,
        )

    assert db.mock_calls == []


def test_collect_operational_metrics_does_not_modify_state(
    db_session, authenticated_user_factory
):
    current_time = datetime(2026, 12, 22, 14, 30, tzinfo=UTC)
    created_at = current_time - timedelta(minutes=10)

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
        idempotency_key="metrics-read-only",
    )

    job.status = JobStatus.RUNNING
    job.lease_expires_at = current_time - timedelta(minutes=1)

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    message = db_session.execute(stmt).scalar_one()

    message.created_at = created_at
    message.available_at = created_at
    db_session.commit()

    jobs_before = db_session.execute(select(Job.__table__)).all()
    messages_before = db_session.execute(select(OutboxMessage.__table__)).all()

    with (
        patch.object(Session, "commit", wraps=db_session.commit) as commit_mock,
        patch.object(Session, "rollback", wraps=db_session.rollback) as rollback_mock,
        patch.object(Session, "flush", wraps=db_session.flush) as flush_mock,
    ):
        snapshot = collect_operational_metrics(
            db=db_session,
            current_time=current_time,
        )

    assert snapshot == OperationalMetricsSnapshot(
        pending_outbox_messages=1,
        oldest_pending_outbox_age_seconds=600.0,
        expired_running_jobs=1,
    )

    commit_mock.assert_not_called()
    rollback_mock.assert_not_called()
    flush_mock.assert_not_called()

    assert not db_session.new
    assert not db_session.dirty
    assert not db_session.deleted

    db_session.expire_all()

    jobs_after = db_session.execute(select(Job.__table__)).all()
    messages_after = db_session.execute(select(OutboxMessage.__table__)).all()

    assert jobs_after == jobs_before
    assert messages_after == messages_before
