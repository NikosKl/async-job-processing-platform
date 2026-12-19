import asyncio
from datetime import UTC, datetime, timedelta
from functools import partial
from unittest.mock import AsyncMock, patch

import httpx
from sqlalchemy import select
from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeOutError

from app.domain.enums import (
    JobAttemptStatus,
    JobStatus,
    OutboxEventType,
    RepositoryStatus,
)
from app.domain.repository_analysis import RepositoryAnalysisResult
from app.models import Job, JobAttempt, OutboxMessage, RepositoryAnalysisItem
from app.providers.github import github_client_context
from app.repositories.user import create_user
from app.schemas.jobs import CreateJobRequest, RepositoryBatchAnalysisInput
from app.services.job_execution_service import save_item_result_and_update_progress
from app.services.job_request import hash_job_request
from app.services.job_service import create_job
from app.services.repository_analysis_handler import analyze_repositories_with_retries
from app.worker.tasks import process_job


def test_process_job_completes_queued_job(test_session_factory):
    reference_time = datetime(2026, 11, 13, 14, 30, tzinfo=UTC)
    fastapi_push = reference_time - timedelta(days=5)
    sqlalchemy_push = reference_time - timedelta(days=181)

    def handler(http_request: httpx.Request) -> httpx.Response:
        if http_request.url.path == "/repos/fastapi/fastapi":
            owner, repo = "fastapi", "fastapi"
            stars, forks, open_issues = 100, 20, 5
            language = "python"
            archived = True
            pushed_at = fastapi_push.isoformat()

        elif http_request.url.path == "/repos/sqlalchemy/sqlalchemy":
            owner, repo = "sqlalchemy", "sqlalchemy"
            stars, forks, open_issues = 250, 50, 10
            language = "c"
            archived = False
            pushed_at = sqlalchemy_push.isoformat()

        else:
            raise AssertionError(f"Unexpected GitHub request: {http_request.url}")

        return httpx.Response(
            status_code=200,
            json={
                "owner": {"login": owner},
                "name": repo,
                "stargazers_count": stars,
                "forks_count": forks,
                "open_issues_count": open_issues,
                "language": language,
                "archived": archived,
                "pushed_at": pushed_at,
            },
            request=http_request,
        )

    transport = httpx.MockTransport(handler)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="hashed_password",
        )

        job = create_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="test-key-123",
            request_hash=hash_job_request(request),
        )

        job_id = job.id
        db.commit()

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.QUEUED
        assert job.attempt_count == 0

    with patch("app.worker.tasks.DBSession", new=test_session_factory):
        with patch(
            "app.worker.tasks.github_client_context",
            new=partial(github_client_context, transport=transport),
        ):
            with (
                patch("app.services.job_execution_service.datetime") as clock_mock,
                patch("app.worker.tasks.datetime") as task_clock_mock,
            ):
                clock_mock.now.return_value = reference_time
                task_clock_mock.now.return_value = reference_time

                process_job.run(str(job_id))

    with test_session_factory() as db:
        stmt = select(Job).where(Job.id == job_id)
        job = db.scalars(stmt).one()

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempts = db.scalars(stmt).all()

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == job_id
        )
        analysis_items = db.scalars(stmt).all()

        assert len(analysis_items) == 2

        expected_metrics = {
            "fastapi": (100, 20, 5, "python", True, fastapi_push, "HIGH"),
            "sqlalchemy": (250, 50, 10, "c", False, sqlalchemy_push, "LOW"),
        }

        for item in analysis_items:
            assert item.status == RepositoryStatus.SUCCEEDED

            (
                expected_stars,
                expected_forks,
                expected_issues,
                expected_language,
                expected_archived,
                expected_last_push_at,
                expected_classification,
            ) = expected_metrics[item.repository_name]

            assert item.stars == expected_stars
            assert item.forks == expected_forks
            assert item.open_issues == expected_issues
            assert item.completed_at is not None
            assert item.primary_language == expected_language
            assert item.archived == expected_archived
            assert item.last_push_at == expected_last_push_at
            assert item.activity_classification == expected_classification

        assert job.status == JobStatus.COMPLETED
        assert job.attempt_count == 1
        assert job.progress_completed == 2
        assert job.progress_total == 2
        assert job.result_summary == {
            "total": 2,
            "succeeded": 2,
            "failed": 0,
        }
        assert job.started_at is not None
        assert job.finished_at is not None
        assert job.started_at <= job.finished_at
        assert job.execution_token is None
        assert job.lease_expires_at is None

        assert len(attempts) == 1

        attempt = attempts[0]

        assert attempt.attempt_number == 1
        assert attempt.status == JobAttemptStatus.SUCCEEDED
        assert attempt.finished_at == job.finished_at


def test_process_job_completes_mixed_outcomes(test_session_factory):
    reference_time = datetime(2026, 11, 13, 14, 30, tzinfo=UTC)
    fastapi_push = reference_time - timedelta(days=5)
    sqlalchemy_push = reference_time - timedelta(days=181)

    request_counts: dict[str, int] = {}

    def handler(http_request: httpx.Request) -> httpx.Response:
        path = http_request.url.path
        request_counts[path] = request_counts.get(path, 0) + 1

        if path == "/repos/fastapi/fastapi":
            owner, repo = "fastapi", "fastapi"
            stars, forks, open_issues = 100, 20, 5
            language = "python"
            archived = True
            pushed_at = fastapi_push.isoformat()

        elif path == "/repos/sqlalchemy/sqlalchemy":
            if request_counts[path] == 1:
                return httpx.Response(
                    status_code=503,
                    json={"message": "Service unavailable"},
                    request=http_request,
                )

            owner, repo = "sqlalchemy", "sqlalchemy"
            stars, forks, open_issues = 250, 50, 10
            language = "c"
            archived = False
            pushed_at = sqlalchemy_push.isoformat()

        elif path == "/repos/pallets/flask":
            return httpx.Response(
                status_code=404,
                json={"message": "Not Found"},
                request=http_request,
            )

        elif path == "/repos/django/django":
            return httpx.Response(
                status_code=503,
                json={"message": "Service unavailable"},
                request=http_request,
            )

        else:
            raise AssertionError(f"Unexpected GitHub request: {http_request.url}")

        return httpx.Response(
            status_code=200,
            json={
                "owner": {"login": owner},
                "name": repo,
                "stargazers_count": stars,
                "forks_count": forks,
                "open_issues_count": open_issues,
                "language": language,
                "archived": archived,
                "pushed_at": pushed_at,
            },
            request=http_request,
        )

    transport = httpx.MockTransport(handler)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
                "Pallets/Flask",
                "Django/Django",
            ]
        ),
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="hashed_password",
        )

        job = create_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="test-key-123",
            request_hash=hash_job_request(request),
        )

        job_id = job.id
        db.commit()

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.QUEUED
        assert job.attempt_count == 0

    sleep_durations: list[float] = []

    async def fake_sleep(duration: float) -> None:
        sleep_durations.append(duration)
        await asyncio.sleep(0)

    with patch("app.worker.tasks.DBSession", new=test_session_factory):
        with patch(
            "app.worker.tasks.github_client_context",
            new=partial(github_client_context, transport=transport),
        ):
            with (
                patch("app.services.job_execution_service.datetime") as clock_mock,
                patch("app.worker.tasks.datetime") as task_clock_mock,
            ):
                clock_mock.now.return_value = reference_time
                task_clock_mock.now.return_value = reference_time
                with patch(
                    "app.services.job_execution_service.analyze_repositories_with_retries",
                    new=partial(analyze_repositories_with_retries, sleep=fake_sleep),
                ):
                    process_job.run(str(job_id))

                assert request_counts["/repos/fastapi/fastapi"] == 1
                assert request_counts["/repos/sqlalchemy/sqlalchemy"] == 2
                assert request_counts["/repos/pallets/flask"] == 1
                assert request_counts["/repos/django/django"] == 3

                assert sorted(sleep_durations) == [1, 1, 2]

    with test_session_factory() as db:
        stmt = select(Job).where(Job.id == job_id)
        job = db.scalars(stmt).one()

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempts = db.scalars(stmt).all()

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == job_id
        )
        analysis_items = db.scalars(stmt).all()

        assert len(analysis_items) == 4

        expected_metrics = {
            "fastapi": (100, 20, 5, "python", True, fastapi_push, "HIGH", 1),
            "sqlalchemy": (250, 50, 10, "c", False, sqlalchemy_push, "LOW", 2),
        }

        for item in analysis_items:
            if item.repository_name in expected_metrics:
                assert item.status == RepositoryStatus.SUCCEEDED
                (
                    expected_stars,
                    expected_forks,
                    expected_issues,
                    expected_language,
                    expected_archived,
                    expected_last_push_at,
                    expected_classification,
                    expected_attempt_count,
                ) = expected_metrics[item.repository_name]

                assert item.stars == expected_stars
                assert item.forks == expected_forks
                assert item.open_issues == expected_issues
                assert item.completed_at is not None
                assert item.primary_language == expected_language
                assert item.archived == expected_archived
                assert item.last_push_at == expected_last_push_at
                assert item.activity_classification == expected_classification

                assert item.attempt_count == expected_attempt_count
                assert item.error_type is None
                assert item.error_message is None

            elif item.repository_name == "flask":
                assert item.stars is None
                assert item.forks is None
                assert item.open_issues is None
                assert item.status == RepositoryStatus.FAILED
                assert item.attempt_count == 1
                assert item.error_type == "RepositoryUnavailableError"
                assert item.error_message == "Repository not found or inaccessible"
                assert item.completed_at is not None

            elif item.repository_name == "django":
                assert item.stars is None
                assert item.forks is None
                assert item.open_issues is None
                assert item.status == RepositoryStatus.FAILED
                assert item.attempt_count == 3
                assert item.error_type == "GitHubUnavailableError"
                assert item.error_message == "GitHub is temporarily unavailable"

                assert item.completed_at is not None

        assert job.progress_completed == 4
        assert job.progress_total == 4
        assert job.result_summary == {
            "total": 4,
            "succeeded": 2,
            "failed": 2,
        }
        assert job.status == JobStatus.COMPLETED
        assert job.attempt_count == 1
        assert job.started_at is not None
        assert job.finished_at is not None
        assert job.started_at <= job.finished_at
        assert job.execution_token is None
        assert job.lease_expires_at is None

        assert len(attempts) == 1

        attempt = attempts[0]

        assert attempt.attempt_number == 1
        assert attempt.status == JobAttemptStatus.SUCCEEDED
        assert attempt.finished_at == job.finished_at

        assert attempt.started_at is not None
        assert attempt.finished_at is not None


def test_process_job_handles_rate_limit_outcomes(test_session_factory):
    reference_time = datetime(2026, 11, 13, 14, 30, tzinfo=UTC)
    retry_after_push = reference_time - timedelta(days=5)
    reset_push = reference_time - timedelta(days=181)

    request_counts: dict[str, int] = {}

    def handler(http_request: httpx.Request) -> httpx.Response:
        path = http_request.url.path
        request_counts[path] = request_counts.get(path, 0) + 1

        if path == "/repos/owner/retry-after":
            if request_counts[path] == 1:
                return httpx.Response(
                    status_code=403,
                    headers={"Retry-After": "30"},
                    request=http_request,
                )

            owner, repo = "owner", "retry-after"
            stars, forks, open_issues = 100, 20, 5
            language = "python"
            archived = True
            pushed_at = retry_after_push.isoformat()

        elif path == "/repos/owner/reset":
            if request_counts[path] == 1:
                reset_timestamp = str(reference_time.timestamp() + 120)

                return httpx.Response(
                    status_code=429,
                    headers={
                        "X-RateLimit-Remaining": "0",
                        "X-RateLimit-Reset": reset_timestamp,
                    },
                    request=http_request,
                )

            owner, repo = "owner", "reset"
            stars, forks, open_issues = 250, 50, 10
            language = "c"
            archived = False
            pushed_at = reset_push.isoformat()

        elif path == "/repos/owner/exhausted":
            return httpx.Response(
                status_code=429,
                headers={"Retry-After": "45"},
                request=http_request,
            )

        else:
            raise AssertionError(f"Unexpected GitHub request: {http_request.url}")

        return httpx.Response(
            status_code=200,
            json={
                "owner": {"login": owner},
                "name": repo,
                "stargazers_count": stars,
                "forks_count": forks,
                "open_issues_count": open_issues,
                "language": language,
                "archived": archived,
                "pushed_at": pushed_at,
            },
            request=http_request,
        )

    transport = httpx.MockTransport(handler)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "owner/retry-after",
                "owner/reset",
                "owner/exhausted",
            ]
        ),
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="hashed_password",
        )

        job = create_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="test-key-123",
            request_hash=hash_job_request(request),
        )

        job_id = job.id
        db.commit()

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.QUEUED
        assert job.attempt_count == 0

    sleep_durations: list[float] = []

    async def fake_sleep(duration: float) -> None:
        sleep_durations.append(duration)
        await asyncio.sleep(0)

    with patch("app.worker.tasks.DBSession", new=test_session_factory):
        with patch(
            "app.worker.tasks.github_client_context",
            new=partial(github_client_context, transport=transport),
        ):
            with (
                patch("app.services.job_execution_service.datetime") as clock_mock,
                patch("app.worker.tasks.datetime") as task_clock_mock,
                patch(
                    "app.providers.github.datetime", wraps=datetime
                ) as github_clock_mock,
            ):
                clock_mock.now.return_value = reference_time
                task_clock_mock.now.return_value = reference_time
                github_clock_mock.now.return_value = reference_time

                with patch(
                    "app.services.job_execution_service.analyze_repositories_with_retries",
                    new=partial(analyze_repositories_with_retries, sleep=fake_sleep),
                ):
                    process_job.run(str(job_id))

                assert request_counts["/repos/owner/retry-after"] == 2
                assert request_counts["/repos/owner/reset"] == 2
                assert request_counts["/repos/owner/exhausted"] == 3

                assert sorted(sleep_durations) == [30.0, 45.0, 90.0, 120.0]

        with test_session_factory() as db:
            stmt = select(Job).where(Job.id == job_id)
            job = db.scalars(stmt).one()

            stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
            attempts = db.scalars(stmt).all()

            stmt = select(RepositoryAnalysisItem).where(
                RepositoryAnalysisItem.job_id == job_id
            )
            analysis_items = db.scalars(stmt).all()

            assert len(analysis_items) == 3

            expected_metrics = {
                "retry-after": (
                    100,
                    20,
                    5,
                    "python",
                    True,
                    retry_after_push,
                    "HIGH",
                    2,
                ),
                "reset": (250, 50, 10, "c", False, reset_push, "LOW", 2),
            }

            for item in analysis_items:
                if item.repository_name in expected_metrics:
                    assert item.status == RepositoryStatus.SUCCEEDED
                    (
                        expected_stars,
                        expected_forks,
                        expected_issues,
                        expected_language,
                        expected_archived,
                        expected_last_push_at,
                        expected_classification,
                        expected_attempt_count,
                    ) = expected_metrics[item.repository_name]

                    assert item.stars == expected_stars
                    assert item.forks == expected_forks
                    assert item.open_issues == expected_issues
                    assert item.completed_at is not None
                    assert item.primary_language == expected_language
                    assert item.archived == expected_archived
                    assert item.last_push_at == expected_last_push_at
                    assert item.activity_classification == expected_classification

                    assert item.attempt_count == expected_attempt_count
                    assert item.error_type is None
                    assert item.error_message is None

                elif item.repository_name == "exhausted":
                    assert item.status == RepositoryStatus.FAILED
                    assert item.attempt_count == 3
                    assert item.error_type == "GitHubRateLimitError"
                    assert item.error_message == (
                        "GitHub rate limit exceeded: 45.0 seconds"
                    )
                    assert item.completed_at is not None

                    assert item.stars is None
                    assert item.forks is None
                    assert item.open_issues is None

            assert job.status == JobStatus.COMPLETED
            assert job.attempt_count == 1
            assert job.progress_completed == 3
            assert job.progress_total == 3
            assert job.result_summary == {
                "total": 3,
                "succeeded": 2,
                "failed": 1,
            }

            assert job.started_at is not None
            assert job.finished_at is not None
            assert job.started_at <= job.finished_at
            assert job.execution_token is None
            assert job.lease_expires_at is None

            assert len(attempts) == 1

            attempt = attempts[0]

            assert attempt.attempt_number == 1
            assert attempt.status == JobAttemptStatus.SUCCEEDED
            assert attempt.started_at is not None
            assert attempt.finished_at is not None
            assert attempt.finished_at == job.finished_at


def test_process_job_does_not_reexecute_completed_job(test_session_factory):
    http_requests = []

    def handler(http_request: httpx.Request) -> httpx.Response:
        http_requests.append(http_request.url.path)

        if http_request.url.path == "/repos/fastapi/fastapi":
            owner, repo = "fastapi", "fastapi"
            stars, forks, open_issues = 100, 20, 5
            language = "python"
            archived = True
            pushed_at = "2026-11-05T14:30:00Z"
        elif http_request.url.path == "/repos/sqlalchemy/sqlalchemy":
            owner, repo = "sqlalchemy", "sqlalchemy"
            stars, forks, open_issues = 250, 50, 10
            language = "c"
            archived = False
            pushed_at = "2026-11-03T14:30:00Z"

        else:
            raise AssertionError(f"Unexpected GitHub request: {http_request.url}")

        return httpx.Response(
            status_code=200,
            json={
                "owner": {"login": owner},
                "name": repo,
                "stargazers_count": stars,
                "forks_count": forks,
                "open_issues_count": open_issues,
                "language": language,
                "archived": archived,
                "pushed_at": pushed_at,
            },
            request=http_request,
        )

    transport = httpx.MockTransport(handler)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="hashed_password",
        )

        job = create_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="test-key-123",
            request_hash=hash_job_request(request),
        )

        job_id = job.id
        db.commit()

    with patch("app.worker.tasks.DBSession", new=test_session_factory):
        with patch(
            "app.worker.tasks.github_client_context",
            new=partial(github_client_context, transport=transport),
        ):
            process_job.run(str(job_id))

            assert len(http_requests) == 2

    with test_session_factory() as db:
        stmt = select(Job).where(Job.id == job_id)
        job = db.scalars(stmt).one()

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempts = db.scalars(stmt).all()

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == job_id
        )
        items = db.scalars(stmt).all()

        assert job.status == JobStatus.COMPLETED
        assert job.attempt_count == 1
        assert len(attempts) == 1
        assert len(items) == 2

        original_progress = job.progress_completed
        original_summary = job.result_summary
        original_finished_at = job.finished_at
        original_attempt_id = attempts[0].id

        original_items = [
            (
                item.id,
                item.status,
                item.stars,
                item.forks,
                item.open_issues,
                item.completed_at,
                item.primary_language,
                item.archived,
                item.last_push_at,
            )
            for item in items
        ]

    with patch("app.worker.tasks.DBSession", new=test_session_factory):
        with patch(
            "app.worker.tasks.github_client_context",
            new=partial(github_client_context, transport=transport),
        ):
            process_job.run(str(job_id))

            assert len(http_requests) == 2

    with test_session_factory() as db:
        stmt = select(Job).where(Job.id == job_id)
        job = db.scalars(stmt).one()

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempts = db.scalars(stmt).all()

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == job_id
        )
        items = db.scalars(stmt).all()

        assert job.status == JobStatus.COMPLETED
        assert job.attempt_count == 1
        assert job.progress_completed == original_progress
        assert job.result_summary == original_summary
        assert job.finished_at == original_finished_at

        assert len(attempts) == 1
        assert attempts[0].id == original_attempt_id

        assert [
            (
                item.id,
                item.status,
                item.stars,
                item.forks,
                item.open_issues,
                item.completed_at,
                item.primary_language,
                item.archived,
                item.last_push_at,
            )
            for item in items
        ] == original_items


def test_process_job_schedules_retry_after_execution_failure(test_session_factory):
    reference_time = datetime(2026, 11, 13, 14, 30, tzinfo=UTC)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(repositories=["FastApi/FastApi"]),
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="hashed_password",
        )

        job = create_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="test-key-123",
            request_hash=hash_job_request(request),
        )

        job_id = job.id
        db.commit()

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.QUEUED
        assert job.attempt_count == 0

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        outbox_messages = db.scalars(stmt).all()
        original_message_ids = {message.id for message in outbox_messages}

        assert len(original_message_ids) == 1

        execution_error = SQLAlchemyTimeOutError("Connection pool timeout")

    with (
        patch("app.worker.tasks.DBSession", new=test_session_factory),
        patch(
            "app.worker.tasks._execute_job_with_github",
            new_callable=AsyncMock,
            side_effect=execution_error,
        ) as execute_mock,
        patch("app.worker.tasks.datetime", wraps=datetime) as datetime_mock,
    ):
        datetime_mock.now.return_value = reference_time

        process_job.run(str(job_id))

    execute_mock.assert_called_once()

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.RETRYING
        assert job.attempt_count == 1
        assert job.next_attempt_at == reference_time + timedelta(seconds=30)
        assert job.last_error_type == "TimeoutError"
        assert job.last_error_message == "Connection pool timeout"
        assert job.execution_token is None
        assert job.lease_expires_at is None
        assert job.finished_at is None

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempts = db.scalars(stmt).all()

        assert len(attempts) == 1
        attempt = attempts[0]

        assert attempt.attempt_number == 1
        assert attempt.status == JobAttemptStatus.FAILED
        assert attempt.retryable is True
        assert attempt.finished_at == reference_time
        assert attempt.error_type == "TimeoutError"
        assert attempt.error_message == "Connection pool timeout"

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        outbox_messages = db.scalars(stmt).all()

        new_messages = [
            message
            for message in outbox_messages
            if message.id not in original_message_ids
        ]

        assert len(new_messages) == 1

        retry_message = new_messages[0]

        assert retry_message.event_type == OutboxEventType.PROCESS_JOB
        assert retry_message.available_at == job.next_attempt_at
        assert retry_message.published_at is None

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == job_id
        )
        items = db.scalars(stmt).all()

        assert len(items) == 1

        item = items[0]

        assert item.status == RepositoryStatus.PENDING
        assert item.attempt_count == 0
        assert item.completed_at is None

        assert job.progress_completed == 0
        assert job.progress_total == 1


def test_process_job_retry_resumes_pending_items(test_session_factory):
    reference_time = datetime(2026, 11, 13, 14, 30, tzinfo=UTC)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    with test_session_factory() as creation_db:
        user = create_user(
            db=creation_db,
            email="user@example.com",
            hashed_password="hashed_password",
        )

        job = create_job(
            db=creation_db,
            user_id=user.id,
            request=request,
            idempotency_key="test-key-123",
            request_hash=hash_job_request(request),
        )

        created_job_id = job.id
        creation_db.commit()

    with test_session_factory() as setup_db:
        job = setup_db.get(Job, created_job_id)

        assert job is not None
        assert job.progress_completed == 0
        assert job.progress_total == 2

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == created_job_id
        )
        items = setup_db.scalars(stmt).all()

        assert len(items) == 2
        assert all(item.status == RepositoryStatus.PENDING for item in items)

        fastapi_item_id = next(
            item.id for item in items if item.repository_name == "fastapi"
        )

    async def fake_execute_job(db, job_id, execution_token):
        result = RepositoryAnalysisResult(
            owner="fastapi",
            repository="fastapi",
            stars=100,
            forks=20,
            open_issues=5,
            language="python",
            archived=True,
            last_push_at=reference_time - timedelta(days=5),
        )

        saved = save_item_result_and_update_progress(
            db=db,
            job_id=job_id,
            item_id=fastapi_item_id,
            execution_token=execution_token,
            analysis_result=result,
            completed_at=reference_time,
        )

        assert saved is True

        raise SQLAlchemyTimeOutError("Connection pool timeout")

    with (
        patch("app.worker.tasks.DBSession", new=test_session_factory),
        patch(
            "app.worker.tasks._execute_job_with_github",
            new=fake_execute_job,
        ),
        patch("app.worker.tasks.datetime", wraps=datetime) as clock_mock,
    ):
        clock_mock.now.return_value = reference_time

        process_job.run(str(created_job_id))

    with test_session_factory() as verification_db:
        job = verification_db.get(Job, created_job_id)

        assert job is not None
        assert job.status == JobStatus.RETRYING
        assert job.attempt_count == 1
        assert job.progress_completed == 1
        assert job.progress_total == 2
        assert job.next_attempt_at == reference_time + timedelta(seconds=30)

        retry_at = job.next_attempt_at
        original_started_at = job.started_at

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == created_job_id
        )
        items = verification_db.scalars(stmt).all()

        assert len(items) == 2

        fastapi_item = next(item for item in items if item.repository_name == "fastapi")
        sqlalchemy_item = next(
            item for item in items if item.repository_name == "sqlalchemy"
        )

        assert fastapi_item.status == RepositoryStatus.SUCCEEDED
        assert fastapi_item.stars == 100
        assert fastapi_item.forks == 20
        assert fastapi_item.open_issues == 5
        assert fastapi_item.completed_at == reference_time

        assert sqlalchemy_item.status == RepositoryStatus.PENDING
        assert sqlalchemy_item.completed_at is None

        fastapi_snapshot = (
            fastapi_item.status,
            fastapi_item.attempt_count,
            fastapi_item.stars,
            fastapi_item.forks,
            fastapi_item.open_issues,
            fastapi_item.primary_language,
            fastapi_item.archived,
            fastapi_item.last_push_at,
            fastapi_item.activity_classification,
            fastapi_item.completed_at,
            fastapi_item.error_type,
            fastapi_item.error_message,
        )

        stmt = select(JobAttempt).where(JobAttempt.job_id == created_job_id)
        attempts = verification_db.scalars(stmt).all()

        assert len(attempts) == 1

        first_attempt = attempts[0]

        assert first_attempt.attempt_number == 1
        assert first_attempt.status == JobAttemptStatus.FAILED
        assert first_attempt.retryable is True
        assert first_attempt.finished_at == reference_time
        assert first_attempt.error_type == "TimeoutError"
        assert first_attempt.error_message == "Connection pool timeout"

        first_execution_token = first_attempt.execution_token

        assert first_execution_token is not None

        http_requests = []
        sqlalchemy_push = retry_at - timedelta(days=181)

        def handler(http_request: httpx.Request) -> httpx.Response:
            http_requests.append(http_request.url.path)

            if http_request.url.path != "/repos/sqlalchemy/sqlalchemy":
                raise AssertionError(f"Unexpected GitHub request: {http_request.url}")

            return httpx.Response(
                status_code=200,
                json={
                    "owner": {"login": "sqlalchemy"},
                    "name": "sqlalchemy",
                    "stargazers_count": 250,
                    "forks_count": 50,
                    "open_issues_count": 10,
                    "language": "Python",
                    "archived": False,
                    "pushed_at": sqlalchemy_push.isoformat(),
                },
                request=http_request,
            )

        transport = httpx.MockTransport(handler)

        with (
            patch("app.worker.tasks.DBSession", new=test_session_factory),
            patch(
                "app.worker.tasks.github_client_context",
                new=partial(github_client_context, transport=transport),
            ),
            patch("app.worker.tasks.datetime", wraps=datetime) as task_clock,
            patch(
                "app.services.job_execution_service.datetime",
                wraps=datetime,
            ) as service_clock,
        ):
            early_time = retry_at - timedelta(seconds=1)
            task_clock.now.return_value = early_time
            service_clock.now.return_value = early_time

            process_job.run(str(created_job_id))

            assert http_requests == []

            with test_session_factory() as early_db:
                job = early_db.get(Job, created_job_id)

                assert job is not None
                assert job.status == JobStatus.RETRYING
                assert job.attempt_count == 1
                assert job.progress_completed == 1
                assert job.progress_total == 2
                assert job.next_attempt_at == retry_at
                assert job.started_at == original_started_at
                assert job.execution_token is None
                assert job.lease_expires_at is None
                assert job.finished_at is None

                attempts = early_db.scalars(
                    select(JobAttempt).where(JobAttempt.job_id == created_job_id)
                ).all()

                assert len(attempts) == 1
                assert attempts[0].status == JobAttemptStatus.FAILED
                assert attempts[0].execution_token == first_execution_token

            task_clock.now.return_value = retry_at
            service_clock.now.return_value = retry_at

            process_job.run(str(created_job_id))

        assert http_requests == ["/repos/sqlalchemy/sqlalchemy"]

        with test_session_factory() as final_db:
            job = final_db.get(Job, created_job_id)

            assert job is not None
            assert job.status == JobStatus.COMPLETED
            assert job.attempt_count == 2
            assert job.progress_completed == 2
            assert job.progress_total == 2
            assert job.result_summary == {
                "total": 2,
                "succeeded": 2,
                "failed": 0,
            }
            assert original_started_at == reference_time
            assert job.started_at == original_started_at
            assert job.finished_at == retry_at
            assert job.started_at <= job.finished_at
            assert job.next_attempt_at is None
            assert job.execution_token is None
            assert job.lease_expires_at is None

            items = final_db.scalars(
                select(RepositoryAnalysisItem).where(
                    RepositoryAnalysisItem.job_id == created_job_id
                )
            ).all()

            assert len(items) == 2
            items_by_name = {item.repository_name: item for item in items}

            fastapi_item = items_by_name["fastapi"]

            assert fastapi_item.id == fastapi_item_id
            assert (
                fastapi_item.status,
                fastapi_item.attempt_count,
                fastapi_item.stars,
                fastapi_item.forks,
                fastapi_item.open_issues,
                fastapi_item.primary_language,
                fastapi_item.archived,
                fastapi_item.last_push_at,
                fastapi_item.activity_classification,
                fastapi_item.completed_at,
                fastapi_item.error_type,
                fastapi_item.error_message,
            ) == fastapi_snapshot

            sqlalchemy_item = items_by_name["sqlalchemy"]

            assert sqlalchemy_item.status == RepositoryStatus.SUCCEEDED
            assert sqlalchemy_item.attempt_count == 1
            assert sqlalchemy_item.stars == 250
            assert sqlalchemy_item.forks == 50
            assert sqlalchemy_item.open_issues == 10
            assert sqlalchemy_item.primary_language == "Python"
            assert sqlalchemy_item.archived is False
            assert sqlalchemy_item.last_push_at == sqlalchemy_push
            assert sqlalchemy_item.activity_classification == "LOW"
            assert sqlalchemy_item.completed_at == retry_at
            assert sqlalchemy_item.error_type is None
            assert sqlalchemy_item.error_message is None

            attempts = final_db.scalars(
                select(JobAttempt)
                .where(JobAttempt.job_id == created_job_id)
                .order_by(JobAttempt.attempt_number)
            ).all()

            assert len(attempts) == 2
            first_attempt, second_attempt = attempts

            assert first_attempt.attempt_number == 1
            assert first_attempt.status == JobAttemptStatus.FAILED
            assert first_attempt.execution_token == first_execution_token
            assert first_attempt.retryable is True
            assert first_attempt.finished_at == reference_time
            assert first_attempt.error_type == "TimeoutError"
            assert first_attempt.error_message == "Connection pool timeout"

            assert second_attempt.attempt_number == 2
            assert second_attempt.status == JobAttemptStatus.SUCCEEDED
            assert second_attempt.execution_token != first_execution_token
            assert second_attempt.started_at == retry_at
            assert second_attempt.finished_at == job.finished_at
            assert second_attempt.error_type is None
            assert second_attempt.error_message is None


def test_process_job_permanent_execution_error_fails_job(test_session_factory):
    reference_time = datetime(2026, 12, 8, 14, 30, tzinfo=UTC)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(repositories=["FastApi/FastApi"]),
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="hashed_password",
        )

        job = create_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="test-key-123",
            request_hash=hash_job_request(request),
        )

        job_id = job.id
        db.commit()

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.QUEUED
        assert job.attempt_count == 0

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        messages = db.scalars(stmt).all()

        original_message_ids = {message.id for message in messages}

        assert len(original_message_ids) == 1

    execution_error = RuntimeError("execution failed")

    with (
        patch("app.worker.tasks.DBSession", new=test_session_factory),
        patch(
            "app.worker.tasks._execute_job_with_github",
            new_callable=AsyncMock,
            side_effect=execution_error,
        ) as execute_mock,
        patch("app.worker.tasks.datetime", wraps=datetime) as datetime_mock,
    ):
        datetime_mock.now.return_value = reference_time

        process_job.run(str(job_id))

    execute_mock.assert_awaited_once()

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.FAILED
        assert job.attempt_count == 1
        assert job.next_attempt_at is None
        assert job.last_error_type == "RuntimeError"
        assert job.last_error_message == "execution failed"
        assert job.execution_token is None
        assert job.lease_expires_at is None
        assert job.finished_at == reference_time
        assert job.progress_total == 1
        assert job.progress_completed == 0

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempts = db.scalars(stmt).all()

        assert len(attempts) == 1

        attempt = attempts[0]

        assert attempt.attempt_number == 1
        assert attempt.status == JobAttemptStatus.FAILED
        assert attempt.retryable is False
        assert attempt.finished_at == reference_time
        assert attempt.error_type == "RuntimeError"
        assert attempt.error_message == "execution failed"

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        messages = db.scalars(stmt).all()

        assert len(messages) == 1

        new_messages = [
            message for message in messages if message.id not in original_message_ids
        ]

        assert len(new_messages) == 0

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == job_id
        )
        items = db.scalars(stmt).all()

        assert len(items) == 1
        assert items[0].status == RepositoryStatus.PENDING


def test_process_job_exhausted_retries_fail_job(test_session_factory):
    reference_time = datetime(2026, 12, 8, 14, 30, tzinfo=UTC)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(repositories=["FastApi/FastApi"]),
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="user@example.com",
            hashed_password="hashed_password",
        )

        job = create_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="test-key-123",
            request_hash=hash_job_request(request),
        )

        job_id = job.id
        db.commit()

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.QUEUED
        assert job.attempt_count == 0
        assert job.max_attempts == 3

        stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        messages = db.scalars(stmt).all()

        original_message_ids = {message.id for message in messages}

        assert len(original_message_ids) == 1

    execution_error = SQLAlchemyTimeOutError("connection pool timeout")

    with (
        patch("app.worker.tasks.DBSession", new=test_session_factory),
        patch(
            "app.worker.tasks._execute_job_with_github",
            new_callable=AsyncMock,
            side_effect=execution_error,
        ) as execute_mock,
        patch("app.worker.tasks.datetime", wraps=datetime) as datetime_mock,
    ):
        datetime_mock.now.return_value = reference_time

        process_job.run(str(job_id))

        execute_mock.assert_awaited_once()

        with test_session_factory() as db:
            job = db.get(Job, job_id)

            assert job is not None
            assert job.status == JobStatus.RETRYING
            assert job.attempt_count == 1
            assert job.next_attempt_at == reference_time + timedelta(seconds=30)
            assert job.finished_at is None
            assert job.execution_token is None
            assert job.lease_expires_at is None

            first_retry_at = job.next_attempt_at

        datetime_mock.now.return_value = first_retry_at

        process_job.run(str(job_id))

        assert execute_mock.await_count == 2

        with test_session_factory() as db:
            job = db.get(Job, job_id)

            assert job is not None
            assert job.status == JobStatus.RETRYING
            assert job.attempt_count == 2
            assert job.next_attempt_at == first_retry_at + timedelta(seconds=60)
            assert job.finished_at is None
            assert job.execution_token is None
            assert job.lease_expires_at is None

            second_retry_at = job.next_attempt_at

        datetime_mock.now.return_value = second_retry_at

        process_job.run(str(job_id))

        assert execute_mock.await_count == 3

        with test_session_factory() as db:
            job = db.get(Job, job_id)

            assert job is not None
            assert job.status == JobStatus.FAILED
            assert job.finished_at == second_retry_at
            assert job.attempt_count == 3
            assert job.next_attempt_at is None
            assert job.last_error_type == "TimeoutError"
            assert job.last_error_message == "connection pool timeout"
            assert job.execution_token is None
            assert job.lease_expires_at is None
            assert job.progress_total == 1
            assert job.progress_completed == 0

            stmt = (
                select(JobAttempt)
                .where(JobAttempt.job_id == job_id)
                .order_by(JobAttempt.attempt_number)
            )

            attempts = db.scalars(stmt).all()

            assert len(attempts) == 3

            assert attempts[0].attempt_number == 1
            assert attempts[0].finished_at == reference_time
            assert attempts[1].attempt_number == 2
            assert attempts[1].finished_at == first_retry_at
            assert attempts[2].attempt_number == 3
            assert attempts[2].finished_at == second_retry_at

            for attempt in attempts:
                assert attempt.status == JobAttemptStatus.FAILED
                assert attempt.retryable is True
                assert attempt.error_type == "TimeoutError"
                assert attempt.error_message == "connection pool timeout"

            execution_tokens = {attempt.execution_token for attempt in attempts}

            assert len(execution_tokens) == 3
            assert None not in execution_tokens

            stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
            messages = db.scalars(stmt).all()

            assert len(messages) == 3

            new_messages = [
                message
                for message in messages
                if message.id not in original_message_ids
            ]

            assert len(new_messages) == 2

            for message in new_messages:
                assert message.event_type == OutboxEventType.PROCESS_JOB
                assert message.published_at is None

            available_times = {message.available_at for message in new_messages}

            assert available_times == {first_retry_at, second_retry_at}

            final_attempt_ids = {attempt.id for attempt in attempts}
            final_message_ids = {message.id for message in messages}

        datetime_mock.now.return_value = second_retry_at + timedelta(seconds=60)

        process_job.run(str(job_id))

        assert execute_mock.call_count == 3
        assert execute_mock.await_count == 3

        with test_session_factory() as db:
            job = db.get(Job, job_id)

            assert job is not None
            assert job.status == JobStatus.FAILED
            assert job.attempt_count == 3
            assert job.finished_at == second_retry_at
            assert job.next_attempt_at is None
            assert job.execution_token is None
            assert job.lease_expires_at is None
            assert job.last_error_type == "TimeoutError"
            assert job.last_error_message == "connection pool timeout"
            assert job.progress_completed == 0
            assert job.progress_total == 1

            stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
            attempts = db.scalars(stmt).all()

            assert {attempt.id for attempt in attempts} == final_attempt_ids

            stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
            messages = db.scalars(stmt).all()

            assert {message.id for message in messages} == final_message_ids

            stmt = select(RepositoryAnalysisItem).where(
                RepositoryAnalysisItem.job_id == job_id
            )
            items = db.scalars(stmt).all()

            assert len(items) == 1
            assert items[0].status == RepositoryStatus.PENDING


def test_process_job_isolates_rejected_repository_redirect(
    test_session_factory,
):
    requested_urls = []

    successful_url = "https://api.github.com/repos/fastapi/fastapi"
    redirect_url = "https://api.github.com/repos/old-owner/old-repo"

    def handler(http_request: httpx.Request) -> httpx.Response:
        url = str(http_request.url)
        requested_urls.append(url)

        if url == redirect_url:
            return httpx.Response(
                status_code=301,
                headers={"Location": "https://example.com/repos/new-owner/new-repo"},
            )

        if url == successful_url:
            return httpx.Response(
                status_code=200,
                json={
                    "owner": {"login": "fastapi"},
                    "name": "fastapi",
                    "stargazers_count": 100,
                    "forks_count": 20,
                    "open_issues_count": 5,
                    "language": "Python",
                    "archived": False,
                    "pushed_at": "2026-12-01T14:30:00Z",
                },
            )

        raise AssertionError(f"Unexpected request: {http_request.url}")

    transport = httpx.MockTransport(handler)

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "fastapi/fastapi",
                "old-owner/old-repo",
            ],
        ),
    )

    with test_session_factory() as db:
        user = create_user(
            db=db,
            email="redirect-isolation@example.com",
            hashed_password="unused-test-password",
        )

        job = create_job(
            db=db,
            user_id=user.id,
            request=request,
            idempotency_key="redirect-isolation",
            request_hash=hash_job_request(request),
        )

        job_id = job.id
        db.commit()

    with (
        patch("app.worker.tasks.DBSession", new=test_session_factory),
        patch(
            "app.worker.tasks.github_client_context",
            new=partial(github_client_context, transport=transport),
        ),
    ):
        process_job.run(str(job_id))

    assert sorted(requested_urls) == sorted([successful_url, redirect_url])

    with test_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.COMPLETED
        assert job.attempt_count == 1
        assert job.progress_completed == job.progress_total == 2
        assert job.result_summary == {
            "total": 2,
            "succeeded": 1,
            "failed": 1,
        }
        assert job.finished_at is not None
        assert job.execution_token is None
        assert job.lease_expires_at is None

        items = db.scalars(
            select(RepositoryAnalysisItem).where(
                RepositoryAnalysisItem.job_id == job_id
            )
        ).all()

        assert len(items) == 2
        items_by_name = {item.repository_name: item for item in items}

        successful_item = items_by_name["fastapi"]

        assert successful_item.status == RepositoryStatus.SUCCEEDED
        assert successful_item.stars == 100
        assert successful_item.forks == 20
        assert successful_item.open_issues == 5
        assert successful_item.attempt_count == 1
        assert successful_item.error_type is None
        assert successful_item.completed_at is not None

        failed_item = items_by_name["old-repo"]

        assert failed_item.status == RepositoryStatus.FAILED
        assert failed_item.error_type == "RepositoryUnavailableError"
        assert failed_item.attempt_count == 1
        assert failed_item.stars is None
        assert failed_item.completed_at is not None

        attempt = db.scalars(
            select(JobAttempt).where(JobAttempt.job_id == job_id)
        ).one()

        assert attempt.status == JobAttemptStatus.SUCCEEDED
        assert attempt.finished_at is not None
        assert attempt.error_type is None
        assert attempt.error_message is None
