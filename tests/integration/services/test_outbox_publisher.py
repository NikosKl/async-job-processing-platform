import logging
from datetime import UTC, datetime, timedelta
from unittest.mock import call, patch

import pytest
from kombu.exceptions import OperationalError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.models import OutboxMessage
from app.schemas.jobs import CreateJobRequest, RepositoryBatchAnalysisInput
from app.services.job_service import submit_job
from app.services.outbox_publisher import publish_outbox_batch


def test_publish_outbox_batch_publishes_due_messages_with_correct_job_ids(
    db_session, authenticated_user_factory
):
    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    job_a = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-123",
    )

    job_b = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-456",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id.in_([job_a.id, job_b.id]))

    messages = db_session.scalars(stmt).all()

    messages_by_job_id = {message.job_id: message for message in messages}

    outbox_a = messages_by_job_id[job_a.id]
    outbox_b = messages_by_job_id[job_b.id]

    cutoff = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    outbox_a.available_at = cutoff - timedelta(minutes=10)
    outbox_b.available_at = cutoff - timedelta(minutes=5)

    db_session.flush()

    with patch("app.services.outbox_publisher.publish_process_job") as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    assert publish_mock.call_args_list == [
        call(job_a.id),
        call(job_b.id),
    ]


def test_publish_outbox_batch_success_persists_publication_state(
    db_session, authenticated_user_factory
):
    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-123",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    outbox_message = db_session.scalars(stmt).one()

    cutoff = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    outbox_message.available_at = cutoff - timedelta(minutes=5)
    outbox_message.publish_attempts = 1
    outbox_message.last_error = "broker error"

    db_session.flush()

    with patch("app.services.outbox_publisher.publish_process_job") as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    publish_mock.assert_called_once_with(job.id)

    db_session.expire_all()
    outbox_message = db_session.scalars(stmt).one()

    assert outbox_message.published_at is not None
    assert outbox_message.publish_attempts == 2
    assert outbox_message.last_error is None


def test_publish_outbox_batch_failure_persists_error_and_leaves_message_unpublished(
    db_session, authenticated_user_factory
):
    user, _ = authenticated_user_factory("user@example.com", "password123")

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-123",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    outbox_message = db_session.scalars(stmt).one()

    cutoff = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    outbox_message.available_at = cutoff - timedelta(minutes=5)

    db_session.flush()

    with patch(
        "app.services.outbox_publisher.publish_process_job",
        side_effect=OperationalError("broker unavailable"),
    ):
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    db_session.expire_all()
    outbox_message = db_session.scalars(stmt).one()

    assert outbox_message.published_at is None
    assert outbox_message.publish_attempts == 1
    assert outbox_message.last_error == "broker unavailable"


def test_publish_outbox_batch_failure_does_not_stop_later_message(
    db_session, authenticated_user_factory
):
    user, _ = authenticated_user_factory(
        "user@example.com",
        "password123",
    )

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    job_a = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-123",
    )

    job_b = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-456",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id.in_([job_a.id, job_b.id]))
    messages = db_session.scalars(stmt).all()

    messages_by_job_id = {message.job_id: message for message in messages}

    outbox_a = messages_by_job_id[job_a.id]
    outbox_b = messages_by_job_id[job_b.id]

    cutoff = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    outbox_a.available_at = cutoff - timedelta(minutes=10)
    outbox_b.available_at = cutoff - timedelta(minutes=5)

    db_session.flush()

    with patch(
        "app.services.outbox_publisher.publish_process_job",
        side_effect=[
            OperationalError("broker unavailable"),
            None,
        ],
    ) as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    assert publish_mock.call_args_list == [
        call(job_a.id),
        call(job_b.id),
    ]

    db_session.expire_all()

    messages = db_session.scalars(stmt).all()
    messages_by_job_id = {message.job_id: message for message in messages}

    outbox_a = messages_by_job_id[job_a.id]
    outbox_b = messages_by_job_id[job_b.id]

    assert outbox_a.published_at is None
    assert outbox_a.publish_attempts == 1
    assert outbox_a.last_error == "broker unavailable"

    assert outbox_b.published_at is not None
    assert outbox_b.publish_attempts == 1
    assert outbox_b.last_error is None


def test_publish_outbox_batch_skips_future_and_already_published_messages(
    db_session, authenticated_user_factory
):
    user, _ = authenticated_user_factory(
        "user@example.com",
        "password123",
    )

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    job_a = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-123",
    )

    job_b = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-456",
    )

    job_c = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-789",
    )

    stmt = select(OutboxMessage).where(
        OutboxMessage.job_id.in_([job_a.id, job_b.id, job_c.id])
    )

    messages = db_session.scalars(stmt).all()

    messages_by_job_id = {message.job_id: message for message in messages}

    outbox_a = messages_by_job_id[job_a.id]
    outbox_b = messages_by_job_id[job_b.id]
    outbox_c = messages_by_job_id[job_c.id]

    cutoff = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    outbox_a.available_at = cutoff - timedelta(minutes=5)

    outbox_b.available_at = cutoff + timedelta(minutes=5)

    outbox_c.available_at = cutoff - timedelta(minutes=10)
    outbox_c.published_at = cutoff - timedelta(minutes=2)
    outbox_c.publish_attempts = 1

    db_session.flush()

    with patch("app.services.outbox_publisher.publish_process_job") as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    publish_mock.assert_called_once_with(job_a.id)

    db_session.expire_all()

    messages = db_session.scalars(stmt).all()

    messages_by_job_id = {message.job_id: message for message in messages}

    outbox_a = messages_by_job_id[job_a.id]
    outbox_b = messages_by_job_id[job_b.id]
    outbox_c = messages_by_job_id[job_c.id]

    assert outbox_a.published_at is not None
    assert outbox_a.publish_attempts == 1

    assert outbox_b.published_at is None
    assert outbox_b.publish_attempts == 0

    assert outbox_c.published_at == cutoff - timedelta(minutes=2)
    assert outbox_c.publish_attempts == 1


def test_publish_outbox_batch_respects_limit(db_session, authenticated_user_factory):
    user, _ = authenticated_user_factory(
        "user@example.com",
        "password123",
    )

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    job_a = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-123",
    )

    job_b = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-456",
    )

    job_c = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-789",
    )

    stmt = select(OutboxMessage).where(
        OutboxMessage.job_id.in_([job_a.id, job_b.id, job_c.id])
    )

    messages = db_session.scalars(stmt).all()

    messages_by_job_id = {message.job_id: message for message in messages}

    outbox_a = messages_by_job_id[job_a.id]
    outbox_b = messages_by_job_id[job_b.id]
    outbox_c = messages_by_job_id[job_c.id]

    cutoff = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    outbox_a.available_at = cutoff - timedelta(minutes=15)
    outbox_b.available_at = cutoff - timedelta(minutes=10)
    outbox_c.available_at = cutoff - timedelta(minutes=5)

    db_session.flush()

    with patch("app.services.outbox_publisher.publish_process_job") as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=2,
        )

    assert publish_mock.call_args_list == [
        call(job_a.id),
        call(job_b.id),
    ]

    db_session.expire_all()

    messages = db_session.scalars(stmt).all()

    messages_by_job_id = {message.job_id: message for message in messages}

    outbox_a = messages_by_job_id[job_a.id]
    outbox_b = messages_by_job_id[job_b.id]
    outbox_c = messages_by_job_id[job_c.id]

    assert outbox_a.published_at is not None
    assert outbox_a.publish_attempts == 1

    assert outbox_b.published_at is not None
    assert outbox_b.publish_attempts == 1

    assert outbox_c.published_at is None
    assert outbox_c.publish_attempts == 0


def test_publish_outbox_batch_with_no_due_messages_does_not_publish(
    db_session, authenticated_user_factory
):
    user, _ = authenticated_user_factory(
        "user@example.com",
        "password123",
    )

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-123",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    outbox_message = db_session.scalars(stmt).one()

    cutoff = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    outbox_message.available_at = cutoff + timedelta(minutes=5)

    db_session.flush()

    with patch("app.services.outbox_publisher.publish_process_job") as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    publish_mock.assert_not_called()

    db_session.expire_all()
    outbox_message = db_session.scalars(stmt).one()

    assert outbox_message.published_at is None
    assert outbox_message.publish_attempts == 0
    assert outbox_message.last_error is None


def test_publish_outbox_batch_database_failure_rolls_back_and_propagates(
    db_session, authenticated_user_factory
):
    user, _ = authenticated_user_factory(
        "user@example.com",
        "password123",
    )

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=[
                "FastApi/FastApi",
                "SQLAlchemy/SQLAlchemy",
            ]
        ),
    )

    job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="test-key-123",
    )

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job.id)
    outbox_message = db_session.scalars(stmt).one()

    cutoff = datetime(2026, 10, 2, 12, 0, tzinfo=UTC)

    outbox_message.available_at = cutoff - timedelta(minutes=5)

    db_session.flush()

    with (
        patch("app.services.outbox_publisher.publish_process_job") as publish_mock,
        patch.object(
            db_session,
            "commit",
            side_effect=SQLAlchemyError("database unavailable"),
        ),
    ):
        with pytest.raises(
            SQLAlchemyError,
            match="database unavailable",
        ):
            publish_outbox_batch(
                db=db_session,
                cutoff=cutoff,
                limit=10,
            )

    publish_mock.assert_called_once_with(job.id)

    db_session.expire_all()
    outbox_message = db_session.scalars(stmt).one()

    assert outbox_message.published_at is None
    assert outbox_message.publish_attempts == 0
    assert outbox_message.last_error is None


def test_publish_outbox_batch_logs_committed_publication(
    db_session, authenticated_user_factory, caplog
):
    cutoff = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)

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
        idempotency_key="publication-log",
    )

    job_id = job.id

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message = db_session.scalars(stmt).one()

    message_id = message.id
    message.available_at = cutoff - timedelta(minutes=1)
    db_session.commit()

    caplog.set_level(
        logging.INFO,
        logger="app.services.outbox_publisher",
    )
    caplog.clear()

    with patch("app.services.outbox_publisher.publish_process_job") as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    publish_mock.assert_called_once_with(job_id)

    db_session.expire_all()
    message = db_session.get(OutboxMessage, message_id)

    assert message is not None
    assert message.published_at is not None
    assert message.publish_attempts == 1
    assert message.last_error is None

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.outbox_publisher"
        and record.getMessage()
        in (
            "outbox_message_published",
            "outbox_message_publish_failed",
        )
    ]

    assert len(records) == 1

    record = records[0]
    fields = vars(record)

    assert record.getMessage() == "outbox_message_published"
    assert record.levelno == logging.INFO
    assert fields["job_id"] == str(job_id)
    assert fields["outbox_message_id"] == str(message_id)
    assert "error_type" not in fields


def test_publish_outbox_batch_logs_committed_publication_failure(
    db_session, authenticated_user_factory, caplog
):
    cutoff = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)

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
        idempotency_key="publication-failure-log",
    )

    job_id = job.id

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message = db_session.scalars(stmt).one()

    message_id = message.id
    message.available_at = cutoff - timedelta(minutes=1)
    db_session.commit()

    caplog.set_level(
        logging.INFO,
        logger="app.services.outbox_publisher",
    )
    caplog.clear()

    broker_error = OperationalError("Redis unavailable")

    with patch(
        "app.services.outbox_publisher.publish_process_job",
        side_effect=broker_error,
    ) as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    publish_mock.assert_called_once_with(job_id)

    db_session.expire_all()
    message = db_session.get(OutboxMessage, message_id)

    assert message is not None
    assert message.published_at is None
    assert message.publish_attempts == 1
    assert message.last_error == "Redis unavailable"

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.outbox_publisher"
        and record.getMessage()
        in (
            "outbox_message_published",
            "outbox_message_publish_failed",
        )
    ]

    assert len(records) == 1

    record = records[0]
    fields = vars(record)

    assert record.getMessage() == "outbox_message_publish_failed"
    assert record.levelno == logging.WARNING
    assert fields["job_id"] == str(job_id)
    assert fields["outbox_message_id"] == str(message_id)
    assert fields["error_type"] == "OperationalError"


def test_publish_outbox_batch_logs_mixed_outcomes(
    db_session, authenticated_user_factory, caplog
):
    cutoff = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)

    user, _ = authenticated_user_factory(
        "mixed-publication-log@example.com", "password123"
    )

    request = CreateJobRequest(
        type="repository_batch_analysis",
        input=RepositoryBatchAnalysisInput(
            repositories=["FastApi/FastApi"],
        ),
    )

    failed_job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="mixed-publication-failure",
    )
    successful_job = submit_job(
        db=db_session,
        user_id=user.id,
        request=request,
        idempotency_key="mixed-publication-success",
    )

    failed_job_id = failed_job.id
    successful_job_id = successful_job.id

    messages = db_session.scalars(
        select(OutboxMessage).where(
            OutboxMessage.job_id.in_([failed_job_id, successful_job_id])
        )
    ).all()

    messages_by_job = {message.job_id: message for message in messages}

    failed_message = messages_by_job[failed_job_id]
    successful_message = messages_by_job[successful_job_id]

    failed_message_id = failed_message.id
    successful_message_id = successful_message.id

    failed_message.available_at = cutoff - timedelta(minutes=2)
    successful_message.available_at = cutoff - timedelta(minutes=1)
    db_session.commit()

    def publish(job_id):
        if job_id == failed_job_id:
            raise OperationalError("Redis unavailable")
        assert job_id == successful_job_id

    caplog.set_level(
        logging.INFO,
        logger="app.services.outbox_publisher",
    )
    caplog.clear()

    with patch(
        "app.services.outbox_publisher.publish_process_job",
        side_effect=publish,
    ) as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    assert publish_mock.call_args_list == [
        call(failed_job_id),
        call(successful_job_id),
    ]

    db_session.expire_all()

    failed_message = db_session.get(OutboxMessage, failed_message_id)
    successful_message = db_session.get(OutboxMessage, successful_message_id)

    assert failed_message is not None
    assert failed_message.published_at is None
    assert failed_message.publish_attempts == 1
    assert failed_message.last_error == "Redis unavailable"

    assert successful_message is not None
    assert successful_message.published_at is not None
    assert successful_message.publish_attempts == 1
    assert successful_message.last_error is None

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.outbox_publisher"
        and record.getMessage()
        in (
            "outbox_message_published",
            "outbox_message_publish_failed",
        )
    ]

    assert len(records) == 2

    records_by_message = {
        vars(record)["outbox_message_id"]: record for record in records
    }

    assert set(records_by_message) == {
        str(failed_message_id),
        str(successful_message_id),
    }

    failure_record = records_by_message[str(failed_message_id)]

    assert failure_record.getMessage() == "outbox_message_publish_failed"
    assert failure_record.levelno == logging.WARNING
    assert vars(failure_record)["job_id"] == str(failed_job_id)
    assert vars(failure_record)["error_type"] == "OperationalError"

    success_record = records_by_message[str(successful_message_id)]

    assert success_record.getMessage() == "outbox_message_published"
    assert success_record.levelno == logging.INFO
    assert vars(success_record)["job_id"] == str(successful_job_id)
    assert "error_type" not in vars(success_record)


def test_publish_outbox_batch_does_not_log_when_empty(db_session, caplog):
    cutoff = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)

    assert db_session.scalars(select(OutboxMessage)).all() == []

    caplog.set_level(
        logging.INFO,
        logger="app.services.outbox_publisher",
    )
    caplog.clear()

    with patch("app.services.outbox_publisher.publish_process_job") as publish_mock:
        publish_outbox_batch(
            db=db_session,
            cutoff=cutoff,
            limit=10,
        )

    publish_mock.assert_not_called()

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.outbox_publisher"
        and record.getMessage()
        in (
            "outbox_message_published",
            "outbox_message_publish_failed",
        )
    ]

    assert records == []
    assert db_session.scalars(select(OutboxMessage)).all() == []


@pytest.mark.parametrize(
    "broker_fails",
    [
        pytest.param(False, id="publication-succeeded"),
        pytest.param(True, id="publication-failed"),
    ],
)
def test_publish_outbox_batch_does_not_log_when_commit_fails(
    db_session, authenticated_user_factory, caplog, broker_fails
):
    cutoff = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)

    user, _ = authenticated_user_factory(
        "publication-commit-error@example.com", "password123"
    )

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
        idempotency_key="publication-commit-error",
    )

    job_id = job.id

    stmt = select(OutboxMessage).where(OutboxMessage.job_id == job_id)
    message = db_session.scalars(stmt).one()

    message_id = message.id
    message.available_at = cutoff - timedelta(minutes=1)
    db_session.commit()

    caplog.set_level(
        logging.INFO,
        logger="app.services.outbox_publisher",
    )
    caplog.clear()

    commit_error = SQLAlchemyError("Commit failed")
    broker_error = OperationalError("Redis unavailable") if broker_fails else None

    with (
        patch(
            "app.services.outbox_publisher.publish_process_job",
            side_effect=broker_error,
        ) as publish_mock,
        patch.object(Session, "commit", side_effect=commit_error) as commit_mock,
    ):
        with pytest.raises(SQLAlchemyError) as exc_info:
            publish_outbox_batch(
                db=db_session,
                cutoff=cutoff,
                limit=10,
            )

    assert exc_info.value is commit_error
    publish_mock.assert_called_once_with(job_id)
    commit_mock.assert_called_once_with()

    records = [
        record
        for record in caplog.records
        if record.name == "app.services.outbox_publisher"
        and record.getMessage()
        in (
            "outbox_message_published",
            "outbox_message_publish_failed",
        )
    ]

    assert records == []

    db_session.expire_all()
    message = db_session.get(OutboxMessage, message_id)

    assert message is not None
    assert message.published_at is None
    assert message.publish_attempts == 0
    assert message.last_error is None
    assert message.available_at == cutoff - timedelta(minutes=1)
