import asyncio
import logging
import uuid
from datetime import UTC, datetime, timedelta
from functools import partial
from unittest.mock import patch

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError
from sqlalchemy.orm import Session

from app.domain.enums import (
    JobAttemptStatus,
    JobStatus,
    OutboxEventType,
    RepositoryStatus,
)
from app.domain.exceptions import GitHubUnavailableError, RepositoryUnavailableError
from app.domain.repository_analysis import (
    RepositoryAnalysisFailure,
    RepositoryAnalysisResult,
)
from app.models import Job, JobAttempt, OutboxMessage, RepositoryAnalysisItem
from app.services.job_execution_service import (
    complete_claimed_job,
    execute_claimed_job,
    execute_claimed_job_async,
    fail_claimed_job,
    handle_claimed_job_error,
    save_item_failure_and_update_progress,
    save_item_result_and_update_progress,
    schedule_claimed_job_retry,
)
from app.services.repository_analysis_handler import analyze_repositories_with_retries


@pytest.mark.parametrize(
    ("age", "expected_classification"),
    [
        pytest.param(timedelta(days=5), "HIGH", id="high"),
        pytest.param(timedelta(days=31), "MEDIUM", id="medium"),
        pytest.param(timedelta(days=181), "LOW", id="low"),
        pytest.param(None, None, id="unknown"),
    ],
)
def test_save_item_result_updates_progress_success(
    db_session, claimed_job_factory, age, expected_classification
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    item_id = item.id
    job_id = claimed_job.id

    assert item.status == RepositoryStatus.PENDING

    completed_at = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)
    last_push_at = completed_at - age if age is not None else None

    analysis_result = RepositoryAnalysisResult(
        owner=item.owner,
        repository=item.repository_name,
        stars=10,
        forks=5,
        open_issues=2,
        language="Python",
        archived=True,
        last_push_at=last_push_at,
    )

    result = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=claimed_job.execution_token,
        analysis_result=analysis_result,
        completed_at=completed_at,
        attempt_count=3,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert job.progress_completed == 1

    assert item.status == RepositoryStatus.SUCCEEDED
    assert item.stars == analysis_result.stars
    assert item.forks == analysis_result.forks
    assert item.open_issues == analysis_result.open_issues
    assert item.completed_at == completed_at
    assert item.primary_language == analysis_result.language
    assert item.archived == analysis_result.archived
    assert item.last_push_at == analysis_result.last_push_at
    assert item.activity_classification == expected_classification
    assert item.attempt_count == 3


def test_save_item_result_and_update_progress_repeated_result(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    item_id = item.id
    job_id = claimed_job.id

    assert item.status == RepositoryStatus.PENDING

    analysis_result = RepositoryAnalysisResult(
        owner=item.owner,
        repository=item.repository_name,
        stars=10,
        forks=5,
        open_issues=2,
    )

    completed_at = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    result = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=claimed_job.execution_token,
        analysis_result=analysis_result,
        completed_at=completed_at,
    )

    assert result is True

    second_call = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=claimed_job.execution_token,
        analysis_result=analysis_result,
        completed_at=completed_at,
    )

    assert second_call is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert job.progress_completed == 1
    assert item.status == RepositoryStatus.SUCCEEDED
    assert item.stars == analysis_result.stars
    assert item.forks == analysis_result.forks
    assert item.open_issues == analysis_result.open_issues
    assert item.completed_at == completed_at
    assert item.attempt_count == 1


def test_save_item_result_and_update_progress_wrong_token(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    item_id = item.id
    job_id = claimed_job.id

    assert item.status == RepositoryStatus.PENDING

    item.primary_language = "JavaScript"
    item.archived = True
    item.last_push_at = datetime(2026, 11, 9, 12, 0, tzinfo=UTC)
    item.activity_classification = "LOW"
    db_session.commit()

    analysis_result = RepositoryAnalysisResult(
        owner=item.owner,
        repository=item.repository_name,
        stars=10,
        forks=5,
        open_issues=2,
        language="Python",
        archived=False,
        last_push_at=datetime(2026, 11, 10, 12, 0, tzinfo=UTC),
    )

    completed_at = datetime(2026, 11, 11, 12, 0, tzinfo=UTC)
    wrong_token = uuid.uuid4()

    result = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=wrong_token,
        analysis_result=analysis_result,
        completed_at=completed_at,
    )

    assert result is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert job.progress_completed == 0
    assert item.status == RepositoryStatus.PENDING
    assert item.stars is None
    assert item.forks is None
    assert item.open_issues is None
    assert item.completed_at is None
    assert item.primary_language == "JavaScript"
    assert item.archived is True
    assert item.last_push_at == datetime(2026, 11, 9, 12, 0, tzinfo=UTC)
    assert item.activity_classification == "LOW"


def test_save_item_result_and_update_progress_rejected_item(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    item_id = item.id
    job_id = claimed_job.id

    assert item.status == RepositoryStatus.PENDING

    analysis_result = RepositoryAnalysisResult(
        owner=item.owner,
        repository=item.repository_name,
        stars=10,
        forks=5,
        open_issues=2,
    )

    completed_at = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)
    wrong_item_id = uuid.uuid4()

    result = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=wrong_item_id,
        execution_token=claimed_job.execution_token,
        analysis_result=analysis_result,
        completed_at=completed_at,
    )

    assert result is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert job.progress_completed == 0

    assert item.status == RepositoryStatus.PENDING
    assert item.stars is None
    assert item.forks is None
    assert item.open_issues is None
    assert item.completed_at is None


def test_save_item_result_and_update_progress_rolls_back_on_progress_failure(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    job_id = claimed_job.id
    item_id = item.id

    item.activity_classification = "LOW"
    db_session.commit()

    analysis_result = RepositoryAnalysisResult(
        owner=item.owner,
        repository=item.repository_name,
        stars=10,
        forks=5,
        open_issues=2,
        last_push_at=datetime(2026, 10, 1, 12, 0, tzinfo=UTC),
    )

    completed_at = datetime(2026, 10, 2, 12, 5, tzinfo=UTC)

    with patch(
        "app.services.job_execution_service.increment_job_progress",
        side_effect=SQLAlchemyError("progress update failed"),
    ):
        with pytest.raises(SQLAlchemyError, match="progress update failed"):
            save_item_result_and_update_progress(
                db=db_session,
                job_id=job_id,
                item_id=item_id,
                execution_token=claimed_job.execution_token,
                analysis_result=analysis_result,
                completed_at=completed_at,
            )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert job.progress_completed == 0

    assert item.status == RepositoryStatus.PENDING
    assert item.stars is None
    assert item.forks is None
    assert item.open_issues is None
    assert item.completed_at is None
    assert item.activity_classification == "LOW"


def test_save_item_result_and_update_progress_rolls_back_on_commit_failure(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    job_id = claimed_job.id
    item_id = item.id

    analysis_result = RepositoryAnalysisResult(
        owner=item.owner,
        repository=item.repository_name,
        stars=10,
        forks=5,
        open_issues=2,
    )

    completed_at = datetime(2026, 10, 2, 12, 5, tzinfo=UTC)

    with patch.object(
        Session,
        "commit",
        side_effect=SQLAlchemyError("commit failed"),
    ):
        with pytest.raises(SQLAlchemyError, match="commit failed"):
            save_item_result_and_update_progress(
                db=db_session,
                job_id=job_id,
                item_id=item_id,
                execution_token=claimed_job.execution_token,
                analysis_result=analysis_result,
                completed_at=completed_at,
            )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert job.progress_completed == 0

    assert item.status == RepositoryStatus.PENDING
    assert item.stars is None
    assert item.forks is None
    assert item.open_issues is None
    assert item.completed_at is None


def test_save_item_result_and_update_progress_accumulates_progress(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
            "Pallets/Flask",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id

    for item in items:
        item_id = item.id

        analysis_result = RepositoryAnalysisResult(
            owner=item.owner,
            repository=item.repository_name,
            stars=10,
            forks=5,
            open_issues=2,
        )

        completed_at = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

        result = save_item_result_and_update_progress(
            db=db_session,
            job_id=job_id,
            item_id=item_id,
            execution_token=claimed_job.execution_token,
            analysis_result=analysis_result,
            completed_at=completed_at,
        )

        assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    items = db_session.scalars(stmt).all()

    assert job.progress_completed == 3
    assert len(items) == 3

    for item in items:
        assert item.status == RepositoryStatus.SUCCEEDED


def test_complete_claimed_job_all_successful_items(db_session, claimed_job_factory):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    for item in items:
        assert item.status == RepositoryStatus.PENDING

        analysis_result = RepositoryAnalysisResult(
            owner=item.owner,
            repository=item.repository_name,
            stars=10,
            forks=5,
            open_issues=2,
        )

        result = save_item_result_and_update_progress(
            db=db_session,
            job_id=job_id,
            item_id=item.id,
            execution_token=execution_token,
            analysis_result=analysis_result,
            completed_at=item_completed_at,
        )

        assert result is True

    job_completed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    completed_job = complete_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        completed_at=job_completed_at,
    )

    assert completed_job is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.COMPLETED
    assert job.finished_at == job_completed_at
    assert job.progress_completed == 2
    assert job.result_summary == {
        "total": 2,
        "succeeded": 2,
        "failed": 0,
    }
    assert job.execution_token is None
    assert job.lease_expires_at is None

    assert attempt.status == JobAttemptStatus.SUCCEEDED
    assert attempt.finished_at == job_completed_at
    assert attempt.execution_token == execution_token


def test_complete_claimed_job_mixed_item_results(db_session, claimed_job_factory):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi", "SQLAlchemy/SQLAlchemy", "Pallets/Flask"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    for index, item in enumerate(items):
        if index == 2:
            item.status = RepositoryStatus.FAILED
            item.completed_at = item_completed_at
            db_session.flush()
            db_session.commit()
        else:
            assert item.status == RepositoryStatus.PENDING

            analysis_result = RepositoryAnalysisResult(
                owner=item.owner,
                repository=item.repository_name,
                stars=10,
                forks=5,
                open_issues=2,
            )

            result = save_item_result_and_update_progress(
                db=db_session,
                job_id=job_id,
                item_id=item.id,
                execution_token=execution_token,
                analysis_result=analysis_result,
                completed_at=item_completed_at,
            )

            assert result is True

    job_completed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    completed_job = complete_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        completed_at=job_completed_at,
    )

    assert completed_job is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.COMPLETED
    assert job.progress_completed == 3

    assert job.result_summary == {
        "total": 3,
        "succeeded": 2,
        "failed": 1,
    }

    assert job.finished_at == job_completed_at
    assert job.execution_token is None
    assert job.lease_expires_at is None

    assert attempt.status == JobAttemptStatus.SUCCEEDED
    assert attempt.finished_at == job_completed_at


def test_complete_claimed_job_pending_item_prevents_completion(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    lease_expires_at = claimed_job.lease_expires_at

    assert execution_token is not None

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    for index, item in enumerate(items):
        if index == 1:
            continue

        assert item.status == RepositoryStatus.PENDING

        analysis_result = RepositoryAnalysisResult(
            owner=item.owner,
            repository=item.repository_name,
            stars=10,
            forks=5,
            open_issues=2,
        )

        result = save_item_result_and_update_progress(
            db=db_session,
            job_id=job_id,
            item_id=item.id,
            execution_token=execution_token,
            analysis_result=analysis_result,
            completed_at=item_completed_at,
        )

        assert result is True

    job_completed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    completed_job = complete_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        completed_at=job_completed_at,
    )

    assert completed_job is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.finished_at is None
    assert job.execution_token == execution_token
    assert job.lease_expires_at == lease_expires_at
    assert job.progress_completed == 1

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None


def test_complete_claimed_job_wrong_token_changes_nothing(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    lease_expires_at = claimed_job.lease_expires_at

    assert execution_token is not None

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    for item in items:
        assert item.status == RepositoryStatus.PENDING

        analysis_result = RepositoryAnalysisResult(
            owner=item.owner,
            repository=item.repository_name,
            stars=10,
            forks=5,
            open_issues=2,
        )

        result = save_item_result_and_update_progress(
            db=db_session,
            job_id=job_id,
            item_id=item.id,
            execution_token=execution_token,
            analysis_result=analysis_result,
            completed_at=item_completed_at,
        )

        assert result is True

    job_completed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)
    wrong_execution_token = uuid.uuid4()

    completed_job = complete_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=wrong_execution_token,
        completed_at=job_completed_at,
    )

    assert completed_job is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.finished_at is None
    assert job.execution_token == execution_token
    assert job.lease_expires_at == lease_expires_at
    assert job.progress_completed == 2
    assert job.result_summary is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.execution_token == execution_token


def test_complete_claimed_job_non_running_job_returns_false(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    lease_expires_at = claimed_job.lease_expires_at

    assert execution_token is not None

    claimed_job.status = JobStatus.COMPLETED
    db_session.flush()
    db_session.commit()

    job_completed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    completed_job = complete_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        completed_at=job_completed_at,
    )

    assert completed_job is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.COMPLETED
    assert job.finished_at is None
    assert job.execution_token == execution_token
    assert job.lease_expires_at == lease_expires_at

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.execution_token == execution_token


def test_complete_claimed_job_missing_attempt_raises(db_session, claimed_job_factory):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    lease_expires_at = claimed_job.lease_expires_at

    assert execution_token is not None

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    for item in items:
        assert item.status == RepositoryStatus.PENDING

        analysis_result = RepositoryAnalysisResult(
            owner=item.owner,
            repository=item.repository_name,
            stars=10,
            forks=5,
            open_issues=2,
        )

        result = save_item_result_and_update_progress(
            db=db_session,
            job_id=job_id,
            item_id=item.id,
            execution_token=execution_token,
            analysis_result=analysis_result,
            completed_at=item_completed_at,
        )

        assert result is True

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    db_session.delete(attempt)
    db_session.commit()

    job_completed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    with pytest.raises(RuntimeError, match="Current JobAttempt is missing"):
        complete_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            completed_at=job_completed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.finished_at is None
    assert job.execution_token == execution_token
    assert job.lease_expires_at == lease_expires_at
    assert job.progress_completed == 2
    assert job.result_summary is None


def test_complete_claimed_job_inconsistent_attempt_raises(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    lease_expires_at = claimed_job.lease_expires_at

    assert execution_token is not None

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    for item in items:
        analysis_result = RepositoryAnalysisResult(
            owner=item.owner,
            repository=item.repository_name,
            stars=10,
            forks=5,
            open_issues=2,
        )

        result = save_item_result_and_update_progress(
            db=db_session,
            job_id=job_id,
            item_id=item.id,
            execution_token=execution_token,
            analysis_result=analysis_result,
            completed_at=item_completed_at,
        )

        assert result is True

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    attempt.status = JobAttemptStatus.FAILED
    db_session.flush()
    db_session.commit()

    job_completed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    with pytest.raises(RuntimeError, match="Current JobAttempt is not running"):
        complete_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            completed_at=job_completed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.finished_at is None
    assert job.execution_token == execution_token
    assert job.lease_expires_at == lease_expires_at
    assert job.progress_completed == 2
    assert job.result_summary is None

    assert attempt.status == JobAttemptStatus.FAILED


def test_complete_claimed_job_rolls_back_on_commit_failure(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    lease_expires_at = claimed_job.lease_expires_at

    assert execution_token is not None

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    for item in items:
        analysis_result = RepositoryAnalysisResult(
            owner=item.owner,
            repository=item.repository_name,
            stars=10,
            forks=5,
            open_issues=2,
        )

        result = save_item_result_and_update_progress(
            db=db_session,
            job_id=job_id,
            item_id=item.id,
            execution_token=execution_token,
            analysis_result=analysis_result,
            completed_at=item_completed_at,
        )

        assert result is True

    job_completed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    with patch.object(
        Session,
        "commit",
        side_effect=SQLAlchemyError("commit failed"),
    ):
        with pytest.raises(SQLAlchemyError, match="commit failed"):
            complete_claimed_job(
                db=db_session,
                job_id=job_id,
                execution_token=execution_token,
                completed_at=job_completed_at,
            )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(
        JobAttempt.job_id == job_id, JobAttempt.attempt_number == job.attempt_count
    )
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.finished_at is None
    assert job.execution_token == execution_token
    assert job.lease_expires_at == lease_expires_at
    assert job.progress_completed == 2
    assert job.result_summary is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.execution_token == execution_token


def test_complete_claimed_job_rejects_naive_completion_time(db_session):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    completed_at = datetime(2026, 10, 2, 12, 0)

    with pytest.raises(
        ValueError,
        match="completed_at must be timezone-aware",
    ):
        complete_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            completed_at=completed_at,
        )


def test_execute_claimed_job_persists_results_and_completes_job(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi", "SQLAlchemy/SQLAlchemy"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    result = execute_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(
        JobAttempt.job_id == job_id, JobAttempt.attempt_number == job.attempt_count
    )
    attempt = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    analysis_items = db_session.scalars(stmt).all()

    assert len(analysis_items) == 2

    for item in analysis_items:
        assert item.status == RepositoryStatus.SUCCEEDED
        assert item.stars == 0
        assert item.forks == 0
        assert item.open_issues == 0
        assert item.completed_at is not None

    assert job.status == JobStatus.COMPLETED
    assert job.progress_completed == 2
    assert job.progress_total == 2
    assert job.result_summary == {
        "total": 2,
        "succeeded": 2,
        "failed": 0,
    }
    assert job.finished_at is not None
    assert job.execution_token is None
    assert job.lease_expires_at is None

    assert attempt.status == JobAttemptStatus.SUCCEEDED
    assert attempt.finished_at == job.finished_at
    assert attempt.execution_token == execution_token


def test_execute_claimed_job_skips_existing_terminal_items(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
            "Pallets/Flask",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    items = sorted(items, key=lambda item: item.position)

    pending_item = items[0]
    succeeded_item = items[1]
    failed_item = items[2]

    succeeded_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)
    failed_completed_at = datetime(2026, 10, 2, 12, 2, tzinfo=UTC)

    succeeded_item.status = RepositoryStatus.SUCCEEDED
    succeeded_item.stars = 100
    succeeded_item.forks = 20
    succeeded_item.open_issues = 5
    succeeded_item.completed_at = succeeded_completed_at
    succeeded_item.attempt_count = 2

    failed_item.status = RepositoryStatus.FAILED
    failed_item.completed_at = failed_completed_at
    failed_item.attempt_count = 3
    failed_item.error_type = "AnalysisError"
    failed_item.error_message = "existing failure"

    succeeded_item_id = succeeded_item.id
    failed_item_id = failed_item.id

    db_session.flush()
    db_session.commit()

    analysis_result = RepositoryAnalysisResult(
        owner=pending_item.owner,
        repository=pending_item.repository_name,
        stars=0,
        forks=0,
        open_issues=0,
    )

    with patch(
        "app.services.job_execution_service.run_fake_repository_analysis",
        return_value=analysis_result,
    ) as analysis_mock:
        result = execute_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
        )

    assert result is True

    analysis_mock.assert_called_once_with(
        owner=pending_item.owner,
        repository=pending_item.repository_name,
    )

    db_session.expire_all()

    succeeded_item = db_session.scalars(
        select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.id == succeeded_item_id
        )
    ).one()

    failed_item = db_session.scalars(
        select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.id == failed_item_id
        )
    ).one()

    assert succeeded_item.status == RepositoryStatus.SUCCEEDED
    assert succeeded_item.stars == 100
    assert succeeded_item.forks == 20
    assert succeeded_item.open_issues == 5
    assert succeeded_item.completed_at == succeeded_completed_at
    assert succeeded_item.attempt_count == 2

    assert failed_item.status == RepositoryStatus.FAILED
    assert failed_item.completed_at == failed_completed_at
    assert failed_item.attempt_count == 3
    assert failed_item.error_type == "AnalysisError"
    assert failed_item.error_message == "existing failure"


def test_execute_claimed_job_async_persists_results_and_completes_job(
    db_session, claimed_job_factory
):
    claim_time = datetime.now(UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi", "SQLAlchemy/SQLAlchemy"],
        claim_time=claim_time,
        idempotency_key="async-execution-test",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    class FakeGitHubClient:
        @staticmethod
        async def get_repository(
            owner: str, repository: str
        ) -> RepositoryAnalysisResult:
            if repository == "fastapi":
                stars, forks, open_issues = 100, 50, 7
            elif repository == "sqlalchemy":
                stars, forks, open_issues = 200, 80, 12
            else:
                raise AssertionError(f"Unexpected repository: {repository}")

            return RepositoryAnalysisResult(
                owner=owner,
                repository=repository,
                stars=stars,
                forks=forks,
                open_issues=open_issues,
            )

    result = asyncio.run(
        execute_claimed_job_async(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            github_client=FakeGitHubClient(),
        )
    )

    assert result is True

    db_session.expire_all()

    job = db_session.scalars(select(Job).where(Job.id == job_id)).one()

    assert job.status == JobStatus.COMPLETED
    assert job.progress_total == 2
    assert job.progress_completed == 2
    assert job.result_summary == {
        "total": 2,
        "succeeded": 2,
        "failed": 0,
    }
    assert job.finished_at is not None
    assert job.execution_token is None
    assert job.lease_expires_at is None

    items = db_session.scalars(
        select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    ).all()

    assert len(items) == 2

    expected_metrics = {
        "fastapi": (100, 50, 7),
        "sqlalchemy": (200, 80, 12),
    }

    for item in items:
        assert item.status == RepositoryStatus.SUCCEEDED
        assert item.completed_at is not None

        assert (
            item.stars,
            item.forks,
            item.open_issues,
        ) == expected_metrics[item.repository_name]

    attempt = db_session.scalars(
        select(JobAttempt).where(
            JobAttempt.job_id == job_id,
            JobAttempt.attempt_number == job.attempt_count,
        )
    ).one()

    assert attempt.status == JobAttemptStatus.SUCCEEDED
    assert attempt.finished_at is not None
    assert attempt.execution_token == execution_token


def test_execute_claimed_job_async_preserves_terminal_items(
    db_session, claimed_job_factory
):
    _, _, job, items = claimed_job_factory(
        repositories=["owner/pending", "owner/succeeded", "owner/failed"],
        claim_time=datetime.now(UTC),
        idempotency_key="async-terminal-items",
    )

    job_id = job.id
    token = job.execution_token
    assert token is not None

    items_by_name = {item.repository_name: item for item in items}
    succeeded = items_by_name["succeeded"]
    failed = items_by_name["failed"]

    completed_at = datetime.now(UTC)

    succeeded.status = RepositoryStatus.SUCCEEDED
    succeeded.stars = 100
    succeeded.forks = 20
    succeeded.open_issues = 5
    succeeded.attempt_count = 2
    succeeded.completed_at = completed_at

    failed.status = RepositoryStatus.FAILED
    failed.attempt_count = 3
    failed.completed_at = completed_at
    failed.error_type = "AnalysisError"
    failed.error_message = "existing failure"

    db_session.commit()

    def snapshot(item):
        return (
            item.status,
            item.stars,
            item.forks,
            item.open_issues,
            item.error_type,
            item.error_message,
            item.completed_at,
            item.attempt_count,
        )

    original_terminal_items = {item.id: snapshot(item) for item in [succeeded, failed]}

    class FakeProvider:
        def __init__(self):
            self.calls = []

        async def get_repository(
            self, owner: str, repository: str
        ) -> RepositoryAnalysisResult:
            self.calls.append((owner, repository))
            return RepositoryAnalysisResult(owner, repository, 10, 5, 2)

    provider = FakeProvider()

    result = asyncio.run(
        execute_claimed_job_async(
            db=db_session,
            job_id=job_id,
            execution_token=token,
            github_client=provider,
        )
    )

    assert result is True
    assert provider.calls == [("owner", "pending")]

    db_session.expire_all()

    persisted_items = db_session.scalars(
        select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    ).all()

    for item in persisted_items:
        if item.id in original_terminal_items:
            assert snapshot(item) == original_terminal_items[item.id]

    persisted_job = db_session.get(Job, job_id)
    assert persisted_job is not None
    assert persisted_job.status == JobStatus.COMPLETED
    assert persisted_job.progress_completed == 3
    assert persisted_job.result_summary == {
        "total": 3,
        "succeeded": 2,
        "failed": 1,
    }


def test_execute_claimed_job_async_completes_mixed_outcomes(
    db_session, claimed_job_factory
):
    _, _, claimed_job, _ = claimed_job_factory(
        repositories=[
            "owner/immediate",
            "owner/retry",
            "owner/missing",
            "owner/exhausted",
        ],
        claim_time=datetime.now(UTC),
        idempotency_key="mixed-outcomes",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    assert execution_token is not None

    class FakeProvider:
        def __init__(self):
            self.calls = {}

        async def get_repository(
            self, owner: str, repository: str
        ) -> RepositoryAnalysisResult:
            self.calls[repository] = self.calls.get(repository, 0) + 1

            if repository == "missing":
                raise RepositoryUnavailableError("Repository not found")

            if repository == "exhausted":
                raise GitHubUnavailableError("GitHub is temporarily unavailable")

            if repository == "retry" and self.calls[repository] == 1:
                raise GitHubUnavailableError("GitHub is temporarily unavailable")

            if repository not in {"immediate", "retry"}:
                raise AssertionError(f"Unexpected repository: {repository}")

            return RepositoryAnalysisResult(
                owner=owner,
                repository=repository,
                stars=100,
                forks=20,
                open_issues=5,
            )

    provider = FakeProvider()
    sleep_calls = []

    async def fake_sleep(seconds: float) -> None:
        sleep_calls.append(seconds)
        await asyncio.sleep(0)

    handler = partial(
        analyze_repositories_with_retries,
        sleep=fake_sleep,
    )

    with patch(
        "app.services.job_execution_service.analyze_repositories_with_retries",
        new=handler,
    ):
        result = asyncio.run(
            execute_claimed_job_async(
                db=db_session,
                job_id=job_id,
                execution_token=execution_token,
                github_client=provider,
            )
        )

    assert result is True
    assert provider.calls == {
        "immediate": 1,
        "retry": 2,
        "missing": 1,
        "exhausted": 3,
    }
    assert sorted(sleep_calls) == [1, 1, 2]

    db_session.expire_all()

    job = db_session.get(Job, job_id)
    assert job is not None
    assert job.status == JobStatus.COMPLETED
    assert job.progress_total == 4
    assert job.progress_completed == 4
    assert job.result_summary == {
        "total": 4,
        "succeeded": 2,
        "failed": 2,
    }
    assert job.finished_at is not None
    assert job.execution_token is None
    assert job.lease_expires_at is None

    items = db_session.scalars(
        select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.job_id == job_id)
    ).all()

    assert len(items) == 4
    items_by_name = {item.repository_name: item for item in items}

    for name, expected_attempts in [("immediate", 1), ("retry", 2)]:
        item = items_by_name[name]
        assert item.status == RepositoryStatus.SUCCEEDED
        assert item.attempt_count == expected_attempts
        assert (item.stars, item.forks, item.open_issues) == (100, 20, 5)
        assert item.error_type is None
        assert item.error_message is None
        assert item.completed_at is not None

    expected_failures = {
        "missing": (
            1,
            "RepositoryUnavailableError",
            "Repository not found",
        ),
        "exhausted": (
            3,
            "GitHubUnavailableError",
            "GitHub is temporarily unavailable",
        ),
    }

    for name, (attempts, error_type, error_message) in expected_failures.items():
        item = items_by_name[name]
        assert item.status == RepositoryStatus.FAILED
        assert item.attempt_count == attempts
        assert item.error_type == error_type
        assert item.error_message == error_message
        assert item.completed_at is not None
        assert item.stars is None
        assert item.forks is None
        assert item.open_issues is None

    attempt = db_session.scalars(
        select(JobAttempt).where(
            JobAttempt.job_id == job_id,
            JobAttempt.attempt_number == job.attempt_count,
        )
    ).one()

    assert attempt.status == JobAttemptStatus.SUCCEEDED
    assert attempt.finished_at is not None


def test_save_item_failure_and_update_progress_succeeds(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    item_id = item.id
    job_id = item.job_id

    assert item.status == RepositoryStatus.PENDING
    assert claimed_job.progress_completed == 0

    failure_result = RepositoryAnalysisFailure(
        error_type="GitHubUnavailableError",
        error_message="GitHub is temporarily unavailable",
        attempt_count=3,
    )

    completed_at = datetime.now(UTC)

    result = save_item_failure_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=claimed_job.execution_token,
        failure=failure_result,
        completed_at=completed_at,
    )

    assert result is True

    assert item.status == RepositoryStatus.FAILED
    assert item.error_type == "GitHubUnavailableError"
    assert item.error_message == "GitHub is temporarily unavailable"
    assert item.attempt_count == 3
    assert item.completed_at == completed_at
    assert claimed_job.progress_completed == 1


def test_save_item_failure_and_update_progress_rejects_stale_token(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    item_id = item.id
    job_id = item.job_id

    assert item.status == RepositoryStatus.PENDING
    assert claimed_job.progress_completed == 0

    failure_result = RepositoryAnalysisFailure(
        error_type="GitHubUnavailableError",
        error_message="GitHub is temporarily unavailable",
        attempt_count=3,
    )

    completed_at = datetime.now(UTC)
    wrong_execution_token = uuid.uuid4()

    result = save_item_failure_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=wrong_execution_token,
        failure=failure_result,
        completed_at=completed_at,
    )

    assert result is False

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.error_type is None
    assert item.error_message is None
    assert item.completed_at is None

    assert claimed_job.progress_completed == 0


def test_save_item_failure_and_update_progress_rejects_duplicate_failure(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    item_id = item.id
    job_id = item.job_id

    assert item.status == RepositoryStatus.PENDING
    assert claimed_job.progress_completed == 0

    failure_result = RepositoryAnalysisFailure(
        error_type="GitHubUnavailableError",
        error_message="GitHub is temporarily unavailable",
        attempt_count=3,
    )

    completed_at = datetime.now(UTC)

    first_result = save_item_failure_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=claimed_job.execution_token,
        failure=failure_result,
        completed_at=completed_at,
    )

    assert first_result is True

    second_result = save_item_failure_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=item_id,
        execution_token=claimed_job.execution_token,
        failure=failure_result,
        completed_at=completed_at,
    )

    assert second_result is False

    assert item.status == RepositoryStatus.FAILED
    assert item.error_type == "GitHubUnavailableError"
    assert item.error_message == "GitHub is temporarily unavailable"
    assert item.attempt_count == 3
    assert item.completed_at == completed_at
    assert claimed_job.progress_completed == 1


def test_save_item_failure_and_update_progress_rolls_back_on_progress_error(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    item = items[0]
    item_id = item.id
    job_id = item.job_id

    assert item.status == RepositoryStatus.PENDING
    assert claimed_job.progress_completed == 0

    failure_result = RepositoryAnalysisFailure(
        error_type="GitHubUnavailableError",
        error_message="GitHub is temporarily unavailable",
        attempt_count=3,
    )

    completed_at = datetime.now(UTC)

    with patch(
        "app.services.job_execution_service.increment_job_progress",
        side_effect=SQLAlchemyError("progress update failed"),
    ):
        with pytest.raises(SQLAlchemyError, match="progress update failed"):
            save_item_failure_and_update_progress(
                db=db_session,
                job_id=job_id,
                item_id=item_id,
                execution_token=claimed_job.execution_token,
                failure=failure_result,
                completed_at=completed_at,
            )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(RepositoryAnalysisItem).where(RepositoryAnalysisItem.id == item_id)
    item = db_session.scalars(stmt).one()

    assert job.progress_completed == 0

    assert item.status == RepositoryStatus.PENDING
    assert item.attempt_count == 0
    assert item.error_type is None
    assert item.error_message is None
    assert item.completed_at is None


@pytest.mark.parametrize("retryable", [False, True])
def test_fail_claimed_job_marks_job_and_attempt_failed(
    db_session, claimed_job_factory, retryable
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    successful_item, pending_item = items

    assert successful_item.status == RepositoryStatus.PENDING
    assert pending_item.status == RepositoryStatus.PENDING

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    analysis_result = RepositoryAnalysisResult(
        owner=successful_item.owner,
        repository=successful_item.repository_name,
        stars=10,
        forks=5,
        open_issues=2,
    )

    result = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=successful_item.id,
        execution_token=execution_token,
        analysis_result=analysis_result,
        completed_at=item_completed_at,
    )

    assert result is True

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    failed_job = fail_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="WorkerExecutionError",
        error_message="Job execution failed",
        retryable=retryable,
        failed_at=failed_at,
    )

    assert failed_job is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.FAILED
    assert job.finished_at == failed_at
    assert job.last_error_type == "WorkerExecutionError"
    assert job.last_error_message == "Job execution failed"
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.next_attempt_at is None
    assert job.attempt_count == 1
    assert job.progress_completed == 1
    assert job.progress_total == 2

    assert attempt.attempt_number == 1
    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.started_at is not None
    assert attempt.finished_at == failed_at
    assert attempt.error_type == "WorkerExecutionError"
    assert attempt.error_message == "Job execution failed"
    assert attempt.retryable is retryable

    assert successful_item.status == RepositoryStatus.SUCCEEDED
    assert successful_item.attempt_count == 1
    assert successful_item.stars == 10
    assert successful_item.forks == 5
    assert successful_item.open_issues == 2
    assert successful_item.completed_at == item_completed_at

    assert pending_item.status == RepositoryStatus.PENDING
    assert pending_item.attempt_count == 0
    assert pending_item.stars is None
    assert pending_item.forks is None
    assert pending_item.open_issues is None
    assert pending_item.completed_at is None


def test_fail_claimed_job_rejects_stale_execution_token(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)
    wrong_execution_token = uuid.uuid4()

    failed_job = fail_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=wrong_execution_token,
        error_type="WorkerExecutionError",
        error_message="Job execution failed",
        retryable=False,
        failed_at=failed_at,
    )

    assert failed_job is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None
    assert job.execution_token == execution_token

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None


def test_fail_claimed_job_rejects_non_running_job(db_session, claimed_job_factory):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    claimed_job.status = JobStatus.COMPLETED
    db_session.commit()

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    failed_job = fail_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="WorkerExecutionError",
        error_message="Job execution failed",
        retryable=False,
        failed_at=failed_at,
    )

    assert failed_job is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.COMPLETED
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None
    assert job.execution_token == execution_token

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None


def test_fail_claimed_job_rejects_duplicate_failure(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    failed_at = datetime(2026, 12, 1, 12, 3, tzinfo=UTC)

    first_result = fail_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="WorkerExecutionError",
        error_message="Job execution failed",
        retryable=False,
        failed_at=failed_at,
    )

    assert first_result is True

    second_failed_at = datetime(2026, 12, 1, 12, 4, tzinfo=UTC)

    second_result = fail_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="AnotherError",
        error_message="Second failure",
        retryable=True,
        failed_at=second_failed_at,
    )

    assert second_result is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.FAILED
    assert job.last_error_type == "WorkerExecutionError"
    assert job.last_error_message == "Job execution failed"
    assert job.finished_at == failed_at

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.error_type == "WorkerExecutionError"
    assert attempt.error_message == "Job execution failed"
    assert attempt.retryable is False
    assert attempt.finished_at == failed_at


def test_fail_claimed_job_rejects_non_running_attempt(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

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

    attempt.status = JobAttemptStatus.FAILED
    db_session.commit()

    failed_at = datetime(2026, 12, 1, 12, 3, tzinfo=UTC)

    with pytest.raises(
        RuntimeError,
        match="JobAttempt is not running",
    ):
        fail_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error_type="WorkerExecutionError",
            error_message="Job execution failed",
            retryable=False,
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None


def test_fail_claimed_job_rejects_missing_attempt(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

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

    db_session.delete(attempt)
    db_session.commit()

    failed_at = datetime(2026, 12, 1, 12, 3, tzinfo=UTC)

    with pytest.raises(
        RuntimeError,
        match="JobAttempt not found",
    ):
        fail_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error_type="WorkerExecutionError",
            error_message="Job execution failed",
            retryable=False,
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one_or_none()

    assert attempt is None


def test_fail_claimed_job_rejects_attempt_token_mismatch(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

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

    wrong_execution_token = uuid.uuid4()
    attempt.execution_token = wrong_execution_token
    db_session.commit()

    failed_at = datetime(2026, 12, 1, 12, 3, tzinfo=UTC)

    with pytest.raises(
        RuntimeError,
        match="JobAttempt execution token mismatch",
    ):
        fail_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error_type="WorkerExecutionError",
            error_message="Job execution failed",
            retryable=False,
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.execution_token == wrong_execution_token
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None


def test_fail_claimed_job_rolls_back_on_commit_failure(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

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
    original_retryable = attempt.retryable

    failed_at = datetime(2026, 12, 1, 12, 3, tzinfo=UTC)

    with patch.object(
        Session,
        "commit",
        side_effect=RuntimeError("commit failure"),
    ):
        with pytest.raises(RuntimeError, match="commit failure"):
            fail_claimed_job(
                db=db_session,
                job_id=job_id,
                execution_token=execution_token,
                error_type="WorkerExecutionError",
                error_message="Job execution failed",
                retryable=False,
                failed_at=failed_at,
            )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.retryable == original_retryable


def test_fail_claimed_job_truncates_error_details(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    error_type = "E" * 300
    error_message = "M" * 500
    failed_at = datetime(2026, 12, 1, 12, 3, tzinfo=UTC)

    result = fail_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type=error_type,
        error_message=error_message,
        retryable=False,
        failed_at=failed_at,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.last_error_type == error_type[:255]
    assert job.last_error_message == error_message[:255]

    assert attempt.error_type == error_type[:255]
    assert attempt.error_message == error_message[:255]


def test_fail_claimed_job_rejects_naive_timestamp(db_session, claimed_job_factory):
    claim_time = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    failed_at = datetime(2026, 12, 1, 12, 3)

    with pytest.raises(ValueError, match="failed_at must be timezone-aware"):
        fail_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error_type="WorkerExecutionError",
            error_message="Job execution failed",
            retryable=False,
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None


def test_schedule_claimed_job_retry_first_attempt(db_session, claimed_job_factory):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    result = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="WorkerExecutionError",
        error_message="Temporary execution failure",
        failed_at=failed_at,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    outbox_messages = db_session.scalars(stmt).all()

    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at == failed_at + timedelta(seconds=30)
    assert job.last_error_type == "WorkerExecutionError"
    assert job.last_error_message == "Temporary execution failure"
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None
    assert job.attempt_count == 1
    assert job.progress_completed == 0
    assert job.progress_total == 1

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.attempt_number == 1
    assert attempt.started_at is not None
    assert attempt.finished_at == failed_at
    assert attempt.error_type == "WorkerExecutionError"
    assert attempt.error_message == "Temporary execution failure"
    assert attempt.retryable is True

    assert len(outbox_messages) == 2

    retry_messages = []

    for message in outbox_messages:
        if message.available_at == job.next_attempt_at:
            retry_messages.append(message)

    assert len(retry_messages) == 1
    retry_message = retry_messages[0]

    assert retry_message.event_type == OutboxEventType.PROCESS_JOB
    assert retry_message.available_at == failed_at + timedelta(seconds=30)


def test_schedule_claimed_job_retry_second_attempt(db_session, claimed_job_factory):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    first_execution_token = claimed_job.execution_token

    assert first_execution_token is not None

    stmt = select(JobAttempt).where(
        JobAttempt.job_id == job_id,
        JobAttempt.attempt_number == 1,
    )
    first_attempt = db_session.scalars(stmt).one()

    first_attempt.status = JobAttemptStatus.FAILED
    first_attempt.finished_at = claim_time + timedelta(minutes=1)
    first_attempt.retryable = True

    second_execution_token = uuid.uuid4()

    claimed_job.attempt_count = 2
    claimed_job.execution_token = second_execution_token

    second_attempt = JobAttempt(
        job_id=job_id,
        attempt_number=2,
        execution_token=second_execution_token,
        status=JobAttemptStatus.RUNNING,
        started_at=claim_time + timedelta(minutes=2),
    )

    db_session.add(second_attempt)
    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    result = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=second_execution_token,
        error_type="WorkerExecutionError",
        error_message="Temporary execution failure",
        failed_at=failed_at,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at == failed_at + timedelta(seconds=60)
    assert job.last_error_type == "WorkerExecutionError"
    assert job.last_error_message == "Temporary execution failure"
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None
    assert job.attempt_count == 2
    assert job.progress_completed == 0
    assert job.progress_total == 1

    stmt = select(JobAttempt).where(
        JobAttempt.job_id == job_id,
        JobAttempt.attempt_number == 1,
    )
    first_attempt = db_session.scalars(stmt).one()

    assert first_attempt.status == JobAttemptStatus.FAILED
    assert first_attempt.finished_at == claim_time + timedelta(minutes=1)
    assert first_attempt.retryable is True

    stmt = select(JobAttempt).where(
        JobAttempt.job_id == job_id,
        JobAttempt.attempt_number == 2,
    )
    second_attempt = db_session.scalars(stmt).one()

    assert second_attempt.status == JobAttemptStatus.FAILED
    assert second_attempt.finished_at == failed_at
    assert second_attempt.error_type == "WorkerExecutionError"
    assert second_attempt.error_message == "Temporary execution failure"
    assert second_attempt.retryable is True

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages) + 1

    new_messages = [
        message for message in messages if message.id not in original_message_ids
    ]

    assert len(new_messages) == 1

    retry_message = new_messages[0]

    assert retry_message.event_type == OutboxEventType.PROCESS_JOB
    assert retry_message.available_at == job.next_attempt_at


def test_schedule_claimed_job_retry_rejects_stale_execution_token(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)
    wrong_execution_token = uuid.uuid4()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_outbox_message_count = len(db_session.scalars(stmt).all())

    assert original_outbox_message_count == 1

    result = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=wrong_execution_token,
        error_type="WorkerExecutionError",
        error_message="Temporary execution failure",
        failed_at=failed_at,
    )

    assert result is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    outbox_messages = db_session.scalars(stmt).all()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.next_attempt_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None
    assert job.attempt_count == 1

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.retryable is None

    assert len(outbox_messages) == original_outbox_message_count


def test_schedule_claimed_job_retry_rejects_duplicate_call(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    first_result = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="WorkerExecutionError",
        error_message="Original failure",
        failed_at=failed_at,
    )

    assert first_result is True

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 2

    second_failed_at = failed_at + timedelta(minutes=1)

    second_result = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="AnotherError",
        error_message="Second failure",
        failed_at=second_failed_at,
    )

    assert second_result is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at == failed_at + timedelta(seconds=30)
    assert job.last_error_type == "WorkerExecutionError"
    assert job.last_error_message == "Original failure"
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None
    assert job.attempt_count == 1

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.finished_at == failed_at
    assert attempt.error_type == "WorkerExecutionError"
    assert attempt.error_message == "Original failure"
    assert attempt.retryable is True

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)

    retry_messages = [
        message for message in messages if message.available_at == job.next_attempt_at
    ]

    assert len(retry_messages) == 1
    assert retry_messages[0].event_type == OutboxEventType.PROCESS_JOB


def test_schedule_claimed_job_retry_rejects_exhausted_attempts(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None
    assert claimed_job.max_attempts == 3

    stmt = select(JobAttempt).where(
        JobAttempt.job_id == job_id,
        JobAttempt.attempt_number == 1,
    )
    first_attempt = db_session.scalars(stmt).one()

    first_attempt.status = JobAttemptStatus.FAILED
    first_attempt.finished_at = claim_time + timedelta(minutes=1)
    first_attempt.retryable = True

    second_attempt = JobAttempt(
        job_id=job_id,
        attempt_number=2,
        execution_token=uuid.uuid4(),
        status=JobAttemptStatus.FAILED,
        started_at=claim_time + timedelta(minutes=1, seconds=10),
        finished_at=claim_time + timedelta(minutes=2),
        retryable=True,
    )

    third_execution_token = uuid.uuid4()

    third_attempt = JobAttempt(
        job_id=job_id,
        attempt_number=3,
        execution_token=third_execution_token,
        status=JobAttemptStatus.RUNNING,
        started_at=claim_time + timedelta(minutes=2, seconds=10),
    )

    claimed_job.attempt_count = 3
    claimed_job.execution_token = third_execution_token

    db_session.add(second_attempt)
    db_session.add(third_attempt)
    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    result = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=third_execution_token,
        error_type="WorkerExecutionError",
        error_message="Temporary execution failure",
        failed_at=failed_at,
    )

    assert result is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.attempt_count == 3
    assert job.max_attempts == 3
    assert job.execution_token == third_execution_token
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None
    assert job.progress_completed == 0
    assert job.progress_total == 1

    stmt = (
        select(JobAttempt)
        .where(JobAttempt.job_id == job_id)
        .order_by(JobAttempt.attempt_number)
    )
    attempts = db_session.scalars(stmt).all()

    assert len(attempts) == 3

    assert attempts[0].attempt_number == 1
    assert attempts[0].status == JobAttemptStatus.FAILED
    assert attempts[0].finished_at == claim_time + timedelta(minutes=1)

    assert attempts[1].attempt_number == 2
    assert attempts[1].status == JobAttemptStatus.FAILED
    assert attempts[1].finished_at == claim_time + timedelta(minutes=2)

    assert attempts[2].attempt_number == 3
    assert attempts[2].status == JobAttemptStatus.RUNNING
    assert attempts[2].execution_token == third_execution_token
    assert attempts[2].finished_at is None
    assert attempts[2].error_type is None
    assert attempts[2].error_message is None
    assert attempts[2].retryable is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)


def test_schedule_claimed_job_retry_rejects_missing_attempt(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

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

    db_session.delete(attempt)
    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    with pytest.raises(RuntimeError, match="JobAttempt not found"):
        schedule_claimed_job_retry(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error_type="WorkerExecutionError",
            error_message="Temporary execution failure",
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.attempt_count == 1
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one_or_none()

    assert attempt is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)


def test_schedule_claimed_job_retry_rejects_non_running_attempt(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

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

    attempt.status = JobAttemptStatus.FAILED
    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    with pytest.raises(RuntimeError, match="JobAttempt is not running"):
        schedule_claimed_job_retry(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error_type="WorkerExecutionError",
            error_message="Temporary execution failure",
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.attempt_count == 1
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)


def test_schedule_claimed_job_retry_rejects_attempt_token_mismatch(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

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

    wrong_execution_token = uuid.uuid4()
    attempt.execution_token = wrong_execution_token
    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    with pytest.raises(
        RuntimeError,
        match="JobAttempt execution token mismatch",
    ):
        schedule_claimed_job_retry(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error_type="WorkerExecutionError",
            error_message="Temporary execution failure",
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.attempt_count == 1
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.execution_token == wrong_execution_token
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)


def test_schedule_claimed_job_retry_rolls_back_on_commit_failure(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    original_lease_expires_at = claimed_job.lease_expires_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    with patch.object(
        Session,
        "commit",
        side_effect=RuntimeError("Simulated commit failure"),
    ):
        with pytest.raises(RuntimeError, match="Simulated commit failure"):
            schedule_claimed_job_retry(
                db=db_session,
                job_id=job_id,
                execution_token=execution_token,
                error_type="WorkerExecutionError",
                error_message="Temporary execution failure",
                failed_at=failed_at,
            )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.lease_expires_at == original_lease_expires_at
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None
    assert job.attempt_count == 1
    assert job.progress_completed == 0
    assert job.progress_total == 1

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.retryable is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)
    assert {message.id for message in messages} == original_message_ids


def test_schedule_claimed_job_retry_preserves_item_states_and_progress(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=[
            "FastApi/FastApi",
            "SQLAlchemy/SQLAlchemy",
        ],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    successful_item, pending_item = items

    assert successful_item.status == RepositoryStatus.PENDING
    assert pending_item.status == RepositoryStatus.PENDING

    item_completed_at = datetime(2026, 10, 2, 12, 1, tzinfo=UTC)

    analysis_result = RepositoryAnalysisResult(
        owner=successful_item.owner,
        repository=successful_item.repository_name,
        stars=10,
        forks=5,
        open_issues=2,
    )

    result = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=successful_item.id,
        execution_token=execution_token,
        analysis_result=analysis_result,
        completed_at=item_completed_at,
    )

    assert result is True

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    retry_result = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="WorkerExecutionError",
        error_message="Temporary execution failure",
        failed_at=failed_at,
    )

    assert retry_result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at == failed_at + timedelta(seconds=30)
    assert job.progress_completed == 1
    assert job.progress_total == 2
    assert job.attempt_count == 1
    assert job.finished_at is None
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.last_error_type == "WorkerExecutionError"
    assert job.last_error_message == "Temporary execution failure"

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.attempt_number == 1
    assert attempt.finished_at == failed_at
    assert attempt.retryable is True
    assert attempt.error_type == "WorkerExecutionError"
    assert attempt.error_message == "Temporary execution failure"

    assert successful_item.status == RepositoryStatus.SUCCEEDED
    assert successful_item.attempt_count == 1
    assert successful_item.stars == 10
    assert successful_item.forks == 5
    assert successful_item.open_issues == 2
    assert successful_item.completed_at == item_completed_at

    assert pending_item.status == RepositoryStatus.PENDING
    assert pending_item.attempt_count == 0
    assert pending_item.stars is None
    assert pending_item.forks is None
    assert pending_item.open_issues is None
    assert pending_item.primary_language is None
    assert pending_item.activity_classification is None
    assert pending_item.completed_at is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages) + 1

    new_messages = [
        message for message in messages if message.id not in original_message_ids
    ]

    assert len(new_messages) == 1

    retry_message = new_messages[0]

    assert retry_message.event_type == OutboxEventType.PROCESS_JOB
    assert retry_message.available_at == job.next_attempt_at


def test_schedule_claimed_job_retry_rejects_naive_timestamp(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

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

    failed_at = datetime(2026, 10, 2, 12, 3)

    with pytest.raises(ValueError, match="failed_at must be timezone-aware"):
        schedule_claimed_job_retry(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error_type="WorkerExecutionError",
            error_message="Temporary execution failure",
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.attempt_count == 1
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.retryable is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)


def test_schedule_claimed_job_retry_truncates_error_details(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    error_type = "E" * 300
    error_message = "M" * 500
    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    result = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type=error_type,
        error_message=error_message,
        failed_at=failed_at,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.last_error_type == error_type[:255]
    assert job.last_error_message == error_message[:255]
    assert job.next_attempt_at == failed_at + timedelta(seconds=30)

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.error_type == error_type[:255]
    assert attempt.error_message == error_message[:255]
    assert attempt.finished_at == failed_at
    assert attempt.retryable is True

    assert len(job.last_error_type) == 255
    assert len(job.last_error_message) == 255
    assert len(attempt.error_type) == 255
    assert len(attempt.error_message) == 255


def test_handle_claimed_job_error_schedules_retryable_error(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)
    error = SQLAlchemyTimeoutError("Connection pool timeout")

    result = handle_claimed_job_error(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error=error,
        failed_at=failed_at,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at == failed_at + timedelta(seconds=30)
    assert job.last_error_type == "TimeoutError"
    assert job.last_error_message == "Connection pool timeout"
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None
    assert job.attempt_count == 1
    assert job.progress_completed == 0
    assert job.progress_total == 1

    assert attempt.attempt_number == 1
    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.finished_at == failed_at
    assert attempt.error_type == "TimeoutError"
    assert attempt.error_message == "Connection pool timeout"
    assert attempt.retryable is True

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages) + 1

    new_messages = [
        message for message in messages if message.id not in original_message_ids
    ]

    assert len(new_messages) == 1

    retry_message = new_messages[0]

    assert retry_message.event_type == OutboxEventType.PROCESS_JOB
    assert retry_message.available_at == job.next_attempt_at


def test_handle_claimed_job_error_fails_permanent_error(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)
    error = RuntimeError("Unexpected execution failure")

    result = handle_claimed_job_error(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error=error,
        failed_at=failed_at,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.FAILED
    assert job.finished_at == failed_at
    assert job.last_error_type == "RuntimeError"
    assert job.last_error_message == "Unexpected execution failure"
    assert job.next_attempt_at is None
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.attempt_count == 1
    assert job.progress_completed == 0
    assert job.progress_total == 1

    assert attempt.attempt_number == 1
    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.finished_at == failed_at
    assert attempt.error_type == "RuntimeError"
    assert attempt.error_message == "Unexpected execution failure"
    assert attempt.retryable is False

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)


def test_handle_claimed_job_error_fails_retryable_error_when_exhausted(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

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

    claimed_job.attempt_count = 3
    attempt.attempt_number = 3

    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)
    error = SQLAlchemyTimeoutError("Connection pool timeout")

    result = handle_claimed_job_error(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error=error,
        failed_at=failed_at,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.FAILED
    assert job.attempt_count == 3
    assert job.max_attempts == 3
    assert job.finished_at == failed_at
    assert job.next_attempt_at is None
    assert job.last_error_type == "TimeoutError"
    assert job.last_error_message == "Connection pool timeout"
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.progress_completed == 0
    assert job.progress_total == 1

    assert attempt.attempt_number == 3
    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.finished_at == failed_at
    assert attempt.error_type == "TimeoutError"
    assert attempt.error_message == "Connection pool timeout"
    assert attempt.retryable is True

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)
    assert {message.id for message in messages} == original_message_ids


def test_handle_claimed_job_error_rejects_stale_execution_token(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    wrong_execution_token = uuid.uuid4()
    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)
    error = SQLAlchemyTimeoutError("Connection pool timeout")

    result = handle_claimed_job_error(
        db=db_session,
        job_id=job_id,
        execution_token=wrong_execution_token,
        error=error,
        failed_at=failed_at,
    )

    assert result is False

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.attempt_count == 1
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.execution_token == execution_token
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.retryable is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)
    assert {message.id for message in messages} == original_message_ids


def test_handle_claimed_job_error_recovers_from_failed_transaction(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    with pytest.raises(DBAPIError) as exc_info:
        db_session.execute(text("SELECT 1 / 0"))

    error = exc_info.value

    assert error.connection_invalidated is False

    failed_at = datetime(2026, 10, 2, 12, 3, tzinfo=UTC)

    result = handle_claimed_job_error(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error=error,
        failed_at=failed_at,
    )

    assert result is True

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.FAILED
    assert job.finished_at == failed_at
    assert job.last_error_type == type(error).__name__
    assert job.last_error_message == str(error)[:255]
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.next_attempt_at is None
    assert job.attempt_count == 1

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.finished_at == failed_at
    assert attempt.error_type == type(error).__name__
    assert attempt.error_message == str(error)[:255]
    assert attempt.retryable is False

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)
    assert {message.id for message in messages} == original_message_ids


def test_handle_claimed_job_error_rejects_naive_timestamp(
    db_session, claimed_job_factory
):
    claim_time = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="test-key-123",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token

    assert execution_token is not None

    db_session.commit()

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_messages = db_session.scalars(stmt).all()

    assert len(original_messages) == 1

    original_message_ids = {message.id for message in original_messages}

    failed_at = datetime(2026, 10, 2, 12, 3)
    error = SQLAlchemyTimeoutError("Connection pool timeout")

    with pytest.raises(ValueError, match="failed_at must be timezone-aware"):
        handle_claimed_job_error(
            db=db_session,
            job_id=job_id,
            execution_token=execution_token,
            error=error,
            failed_at=failed_at,
        )

    db_session.expire_all()

    stmt = select(Job).where(Job.id == job_id)
    job = db_session.scalars(stmt).one()

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.attempt_count == 1
    assert job.next_attempt_at is None
    assert job.finished_at is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.execution_token == execution_token
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.retryable is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    messages = db_session.scalars(stmt).all()

    assert len(messages) == len(original_messages)
    assert {message.id for message in messages} == original_message_ids


def test_complete_claimed_job_logs_committed_completion(
    db_session, claimed_job_factory, caplog
):
    claim_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    item_completed_at = claim_time + timedelta(minutes=1)
    job_completed_at = claim_time + timedelta(minutes=2)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi", "Pallets/Flask"],
        claim_time=claim_time,
        idempotency_key="completion-log",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    attempt_number = claimed_job.attempt_count

    assert execution_token is not None

    successful_item, failed_item = items

    saved = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=successful_item.id,
        execution_token=execution_token,
        analysis_result=RepositoryAnalysisResult(
            owner=successful_item.owner,
            repository=successful_item.repository_name,
            stars=100,
            forks=20,
            open_issues=5,
        ),
        completed_at=item_completed_at,
    )

    assert saved is True

    saved = save_item_failure_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=failed_item.id,
        execution_token=execution_token,
        failure=RepositoryAnalysisFailure(
            error_type="RepositoryUnavailableError",
            error_message="Repository not found or inaccessible",
            attempt_count=1,
        ),
        completed_at=item_completed_at,
    )

    assert saved is True

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_execution_service",
    )
    caplog.clear()

    completed = complete_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        completed_at=job_completed_at,
    )

    assert completed is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.COMPLETED
    assert job.finished_at == job_completed_at
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.result_summary == {
        "total": 2,
        "succeeded": 1,
        "failed": 1,
    }

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_execution_service"
        and record.getMessage() == "job_completed"
    ]

    assert len(records) == 1

    record = records[0]
    fields = vars(record)

    assert record.levelno == logging.INFO
    assert fields["job_id"] == str(job_id)
    assert fields["execution_token"] == str(execution_token)
    assert fields["attempt_number"] == attempt_number
    assert fields["total_items"] == 2
    assert fields["succeeded_items"] == 1
    assert fields["failed_items"] == 1


def test_schedule_claimed_job_retry_logs_committed_retry(
    db_session, claimed_job_factory, caplog
):
    claim_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    failed_at = claim_time + timedelta(minutes=1)
    expected_next_attempt_at = failed_at + timedelta(seconds=30)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="retry-log",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    attempt_number = claimed_job.attempt_count

    assert execution_token is not None

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_execution_service",
    )
    caplog.clear()

    scheduled = schedule_claimed_job_retry(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="TimeoutError",
        error_message="Database connection timed out",
        failed_at=failed_at,
    )

    assert scheduled is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.RETRYING
    assert job.next_attempt_at == expected_next_attempt_at
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.finished_at is None

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.retryable is True
    assert attempt.error_type == "TimeoutError"
    assert attempt.finished_at == failed_at

    stmt = select(OutboxMessage).where(
        OutboxMessage.job_id == job_id,
        OutboxMessage.available_at == expected_next_attempt_at,
    )
    messages = db_session.scalars(stmt).all()

    assert len(messages) == 1
    assert messages[0].event_type == OutboxEventType.PROCESS_JOB
    assert messages[0].published_at is None

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_execution_service"
        and record.getMessage() == "job_retry_scheduled"
    ]

    assert len(records) == 1

    record = records[0]
    fields = vars(record)

    assert record.levelno == logging.INFO
    assert fields["job_id"] == str(job_id)
    assert fields["execution_token"] == str(execution_token)
    assert fields["attempt_number"] == attempt_number
    assert fields["error_type"] == "TimeoutError"
    assert fields["next_attempt_at"] == expected_next_attempt_at.isoformat()


@pytest.mark.parametrize(
    "retryable",
    [
        pytest.param(False, id="false"),
        pytest.param(True, id="true"),
    ],
)
def test_fail_claimed_job_logs_committed_failure(
    db_session, claimed_job_factory, caplog, retryable
):
    claim_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    failed_at = claim_time + timedelta(minutes=1)

    _, _, claimed_job, _ = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="failure-log",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    attempt_number = claimed_job.attempt_count

    assert execution_token is not None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message_ids = db_session.scalars(stmt).all()

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_execution_service",
    )
    caplog.clear()

    failed = fail_claimed_job(
        db=db_session,
        job_id=job_id,
        execution_token=execution_token,
        error_type="RuntimeError",
        error_message="Job execution failed",
        retryable=retryable,
        failed_at=failed_at,
    )

    assert failed is True

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.FAILED
    assert job.finished_at == failed_at
    assert job.execution_token is None
    assert job.lease_expires_at is None
    assert job.next_attempt_at is None
    assert job.last_error_type == "RuntimeError"

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert attempt.status == JobAttemptStatus.FAILED
    assert attempt.retryable is retryable
    assert attempt.error_type == "RuntimeError"
    assert attempt.finished_at == failed_at

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message_ids = db_session.scalars(stmt).all()

    assert message_ids == original_message_ids

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_execution_service"
        and record.getMessage() == "job_failed"
    ]

    assert len(records) == 1

    record = records[0]
    fields = vars(record)

    assert record.levelno == logging.INFO
    assert fields["job_id"] == str(job_id)
    assert fields["execution_token"] == str(execution_token)
    assert fields["attempt_number"] == attempt_number
    assert fields["error_type"] == "RuntimeError"
    assert fields["retryable"] is retryable


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param("complete", id="complete"),
        pytest.param("retry", id="retry"),
        pytest.param("fail", id="fail"),
    ],
)
def test_rejected_stale_transition_does_not_log_success(
    db_session, claimed_job_factory, caplog, operation
):
    claim_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    transition_time = claim_time + timedelta(minutes=2)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="stale-transition-log",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    original_lease = claimed_job.lease_expires_at
    stale_token = uuid.uuid4()

    assert execution_token is not None
    assert stale_token != execution_token

    saved = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=items[0].id,
        execution_token=execution_token,
        analysis_result=RepositoryAnalysisResult(
            owner="fastapi",
            repository="fastapi",
            stars=100,
            forks=20,
            open_issues=5,
        ),
        completed_at=claim_time + timedelta(minutes=1),
    )

    assert saved is True

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message_ids = db_session.scalars(stmt).all()

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_execution_service",
    )
    caplog.clear()

    if operation == "complete":
        result = complete_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=stale_token,
            completed_at=transition_time,
        )
    elif operation == "retry":
        result = schedule_claimed_job_retry(
            db=db_session,
            job_id=job_id,
            execution_token=stale_token,
            error_type="TimeoutError",
            error_message="Database connection timed out",
            failed_at=transition_time,
        )
    else:
        result = fail_claimed_job(
            db=db_session,
            job_id=job_id,
            execution_token=stale_token,
            error_type="RuntimeError",
            error_message="Execution failed",
            retryable=False,
            failed_at=transition_time,
        )

    assert result is False

    transition_records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_execution_service"
        and record.getMessage()
        in (
            "job_completed",
            "job_retry_scheduled",
            "job_failed",
        )
    ]

    assert transition_records == []

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.lease_expires_at == original_lease
    assert job.attempt_count == 1
    assert job.progress_completed == job.progress_total == 1
    assert job.finished_at is None
    assert job.next_attempt_at is None

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.execution_token == execution_token
    assert attempt.finished_at is None
    assert attempt.error_type is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message_ids = db_session.scalars(stmt).all()

    assert message_ids == original_message_ids


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param("complete", id="complete"),
        pytest.param("retry", id="retry"),
        pytest.param("fail", id="fail"),
    ],
)
def test_job_transition_does_not_log_success_when_commit_fails(
    db_session, claimed_job_factory, caplog, operation
):
    claim_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    transition_time = claim_time + timedelta(minutes=2)

    _, _, claimed_job, items = claimed_job_factory(
        repositories=["FastApi/FastApi"],
        claim_time=claim_time,
        idempotency_key="commit-failure-log",
    )

    job_id = claimed_job.id
    execution_token = claimed_job.execution_token
    original_lease = claimed_job.lease_expires_at

    assert execution_token is not None

    saved = save_item_result_and_update_progress(
        db=db_session,
        job_id=job_id,
        item_id=items[0].id,
        execution_token=execution_token,
        analysis_result=RepositoryAnalysisResult(
            owner="fastapi",
            repository="fastapi",
            stars=100,
            forks=20,
            open_issues=5,
        ),
        completed_at=claim_time + timedelta(minutes=1),
    )

    assert saved is True

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    original_message_ids = db_session.scalars(stmt).all()

    caplog.set_level(
        logging.INFO,
        logger="app.services.job_execution_service",
    )
    caplog.clear()

    commit_error = SQLAlchemyError("Commit failed")

    with patch.object(Session, "commit", side_effect=commit_error) as commit_mock:
        with pytest.raises(SQLAlchemyError) as exc_info:
            if operation == "complete":
                complete_claimed_job(
                    db=db_session,
                    job_id=job_id,
                    execution_token=execution_token,
                    completed_at=transition_time,
                )
            elif operation == "retry":
                schedule_claimed_job_retry(
                    db=db_session,
                    job_id=job_id,
                    execution_token=execution_token,
                    error_type="TimeoutError",
                    error_message="Database connection timed out",
                    failed_at=transition_time,
                )
            else:
                fail_claimed_job(
                    db=db_session,
                    job_id=job_id,
                    execution_token=execution_token,
                    error_type="RuntimeError",
                    error_message="Execution failed",
                    retryable=False,
                    failed_at=transition_time,
                )

    assert exc_info.value is commit_error
    commit_mock.assert_called_once_with()

    transition_records = [
        record
        for record in caplog.records
        if record.name == "app.services.job_execution_service"
        and record.getMessage()
        in (
            "job_completed",
            "job_retry_scheduled",
            "job_failed",
        )
    ]

    assert transition_records == []

    db_session.expire_all()
    job = db_session.get(Job, job_id)

    assert job is not None
    assert job.status == JobStatus.RUNNING
    assert job.execution_token == execution_token
    assert job.lease_expires_at == original_lease
    assert job.attempt_count == 1
    assert job.progress_completed == job.progress_total == 1
    assert job.finished_at is None
    assert job.next_attempt_at is None
    assert job.result_summary is None
    assert job.last_error_type is None
    assert job.last_error_message is None

    stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
    attempt = db_session.scalars(stmt).one()

    assert attempt.status == JobAttemptStatus.RUNNING
    assert attempt.execution_token == execution_token
    assert attempt.finished_at is None
    assert attempt.error_type is None
    assert attempt.error_message is None
    assert attempt.retryable is None

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message_ids = db_session.scalars(stmt).all()

    assert message_ids == original_message_ids
