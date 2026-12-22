from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

from prometheus_client import CONTENT_TYPE_LATEST
from prometheus_client.parser import text_string_to_metric_families
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from app.domain.enums import JobStatus, OutboxEventType
from app.models import Job, OutboxMessage
from app.schemas.jobs import CreateJobRequest, RepositoryBatchAnalysisInput
from app.services.job_service import submit_job


def test_metrics_endpoint_returns_zeros_when_empty(client, db_session):
    assert db_session.scalars(select(Job)).all() == []
    assert db_session.scalars(select(OutboxMessage)).all() == []

    response = client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"] == CONTENT_TYPE_LATEST

    families = {
        family.name: family for family in text_string_to_metric_families(response.text)
    }

    expected_names = {
        "job_platform_pending_outbox_messages",
        "job_platform_oldest_pending_outbox_age_seconds",
        "job_platform_expired_running_jobs",
    }

    assert set(families) == expected_names

    for name in expected_names:
        family = families[name]

        assert family.type == "gauge"
        assert len(family.samples) == 1

        sample = family.samples[0]

        assert sample.name == name
        assert sample.labels == {}
        assert sample.value == 0.0


def test_metrics_endpoint_returns_database_values(
    client, db_session, authenticated_user_factory, monkeypatch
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
        idempotency_key="metrics-endpoint",
    )

    job.status = JobStatus.RUNNING
    job.lease_expires_at = current_time - timedelta(minutes=1)

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    message = db_session.scalars(stmt).one()

    message.created_at = current_time - timedelta(minutes=10)
    message.available_at = current_time - timedelta(minutes=5)

    db_session.add_all(
        [
            OutboxMessage(
                job_id=job.id,
                event_type=OutboxEventType.PROCESS_JOB,
                created_at=current_time - timedelta(minutes=2),
                available_at=current_time + timedelta(minutes=10),
            ),
            OutboxMessage(
                job_id=job.id,
                event_type=OutboxEventType.PROCESS_JOB,
                created_at=current_time - timedelta(hours=1),
                available_at=current_time - timedelta(minutes=50),
                published_at=current_time - timedelta(minutes=40),
            ),
        ]
    )
    db_session.commit()

    datetime_mock = MagicMock()
    datetime_mock.now.return_value = current_time

    monkeypatch.setattr(
        "app.api.routes.metrics.datetime",
        datetime_mock,
    )

    response = client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"] == CONTENT_TYPE_LATEST
    datetime_mock.now.assert_called_once_with(UTC)

    values = {
        sample.name: sample.value
        for family in text_string_to_metric_families(response.text)
        for sample in family.samples
    }

    assert values == {
        "job_platform_pending_outbox_messages": 2.0,
        "job_platform_oldest_pending_outbox_age_seconds": 600.0,
        "job_platform_expired_running_jobs": 1.0,
    }


def test_metrics_endpoint_returns_503_when_collection_fails(client, monkeypatch):
    error = SQLAlchemyError("Sensitive database connection details")
    collect_mock = MagicMock(side_effect=error)
    render_mock = MagicMock()

    monkeypatch.setattr(
        "app.api.routes.metrics.collect_operational_metrics",
        collect_mock,
    )
    monkeypatch.setattr(
        "app.api.routes.metrics.render_operational_metrics",
        render_mock,
    )

    response = client.get("/metrics")

    assert response.status_code == 503
    assert response.json() == {"detail": "Metrics unavailable"}
    assert "Sensitive database connection details" not in response.text

    collect_mock.assert_called_once()
    render_mock.assert_not_called()
