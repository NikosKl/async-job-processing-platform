from datetime import UTC, datetime
from time import monotonic, sleep
from uuid import UUID

import pytest
from sqlalchemy import select

from app.domain.enums import JobAttemptStatus, JobStatus, RepositoryStatus
from app.models import Job, JobAttempt, OutboxMessage, RepositoryAnalysisItem
from app.services.outbox_publisher import publish_outbox_batch


@pytest.mark.usefixtures("e2e_worker")
def test_submitted_job_completes_through_celery(
    e2e_client,
    e2e_session_factory,
    e2e_authenticated_headers,
):
    response = e2e_client.post(
        "/jobs",
        headers={
            **e2e_authenticated_headers,
            "Idempotency-Key": "e2e-happy-path",
        },
        json={
            "type": "repository_batch_analysis",
            "input": {
                "repositories": [
                    "fastapi/fastapi",
                    "pallets/flask",
                ],
            },
        },
    )

    assert response.status_code == 201, response.text
    assert response.json()["status"] == JobStatus.QUEUED.value

    job_id = UUID(response.json()["id"])

    with e2e_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.QUEUED

        message = db.scalars(
            select(OutboxMessage).where(OutboxMessage.job_id == job_id)
        ).one()

        assert message.published_at is None
        message_id = message.id

    with e2e_session_factory() as db:
        publish_outbox_batch(
            db=db,
            cutoff=datetime.now(UTC),
            limit=10,
        )

    deadline = monotonic() + 15
    last_status = None

    while monotonic() < deadline:
        with e2e_session_factory() as db:
            job = db.get(Job, job_id)

            assert job is not None
            last_status = job.status

            if job.status == JobStatus.COMPLETED:
                break

            if job.status == JobStatus.FAILED:
                pytest.fail(
                    f"Job failed: {job.last_error_type}: {job.last_error_message}"
                )

        sleep(0.05)
    else:
        pytest.fail(
            f"Job did not complete within 15 seconds; last status: {last_status}"
        )

    with e2e_session_factory() as db:
        job = db.get(Job, job_id)

        assert job is not None
        assert job.status == JobStatus.COMPLETED
        assert job.progress_completed == job.progress_total == 2
        assert job.attempt_count == 1
        assert job.finished_at is not None
        assert job.execution_token is None
        assert job.lease_expires_at is None
        assert job.result_summary == {
            "total": 2,
            "succeeded": 2,
            "failed": 0,
        }

        message = db.get(OutboxMessage, message_id)

        assert message is not None
        assert message.published_at is not None
        assert message.publish_attempts == 1

        stmt = select(JobAttempt).where(JobAttempt.job_id == job_id)
        attempt = db.scalars(stmt).one()

        assert attempt.attempt_number == 1
        assert attempt.status == JobAttemptStatus.SUCCEEDED
        assert attempt.finished_at is not None
        assert attempt.error_type is None

        stmt = select(RepositoryAnalysisItem).where(
            RepositoryAnalysisItem.job_id == job_id
        )
        items = db.scalars(stmt).all()

        assert len(items) == 2

        expected_metrics = {
            ("fastapi", "fastapi"): (100, 20, 5),
            ("pallets", "flask"): (200, 30, 10),
        }

        assert {(item.owner, item.repository_name) for item in items} == set(
            expected_metrics
        )

        for item in items:
            assert item.status == RepositoryStatus.SUCCEEDED
            assert item.attempt_count == 1
            assert item.completed_at is not None
            assert item.error_type is None
            assert (
                item.stars,
                item.forks,
                item.open_issues,
            ) == expected_metrics[(item.owner, item.repository_name)]
