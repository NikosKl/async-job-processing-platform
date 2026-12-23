import json
import logging
import sys
from datetime import UTC, datetime

import pytest

from app.core.logging import JsonFormatter, configure_logging


def test_json_formatter_formats_basic_record():
    reference_time = datetime(2026, 12, 20, 14, 30, tzinfo=UTC)

    record = logging.LogRecord(
        name="app.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Application started",
        args=(),
        exc_info=None,
    )
    record.created = reference_time.timestamp()

    output = JsonFormatter().format(record)
    data = json.loads(output)

    assert data == {
        "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
        "level": "INFO",
        "logger": "app.test",
        "message": "Application started",
    }


def test_json_formatter_preserves_retry_fields():
    reference_time = datetime(2026, 12, 20, 14, 30, tzinfo=UTC)
    retry_at = "2026-12-20T14:30:30+00:00"

    logger = logging.getLogger("app.services.repository_analysis_handler")

    record = logger.makeRecord(
        name=logger.name,
        level=logging.INFO,
        fn=__file__,
        lno=1,
        msg="repository_retry_scheduled",
        args=(),
        exc_info=None,
        extra={
            "item_id": "550e8400-e29b-41d4-a716-446655440000",
            "repository": "fastapi/fastapi",
            "failed_attempt_number": 1,
            "next_attempt_number": 2,
            "error_type": "GitHubRateLimitError",
            "delay_seconds": 30.0,
            "expected_retry_at": retry_at,
        },
    )
    record.created = reference_time.timestamp()

    data = json.loads(JsonFormatter().format(record))

    assert data == {
        "timestamp": reference_time.isoformat(),
        "level": "INFO",
        "logger": logger.name,
        "message": "repository_retry_scheduled",
        "item_id": "550e8400-e29b-41d4-a716-446655440000",
        "repository": "fastapi/fastapi",
        "failed_attempt_number": 1,
        "next_attempt_number": 2,
        "error_type": "GitHubRateLimitError",
        "delay_seconds": 30.0,
        "expected_retry_at": retry_at,
    }

    assert type(data["failed_attempt_number"]) is int
    assert type(data["next_attempt_number"]) is int
    assert type(data["delay_seconds"]) is float


def test_json_formatter_renders_message_arguments():
    reference_time = datetime(2026, 12, 20, 14, 30, tzinfo=UTC)

    record = logging.LogRecord(
        name="app.test",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="Retrying %s in %.1f seconds",
        args=("fastapi/fastapi", 30.0),
        exc_info=None,
    )
    record.created = reference_time.timestamp()

    data = json.loads(JsonFormatter().format(record))

    assert data == {
        "timestamp": reference_time.isoformat(),
        "level": "INFO",
        "logger": "app.test",
        "message": "Retrying fastapi/fastapi in 30.0 seconds",
    }


def test_json_formatter_includes_exception():
    reference_time = datetime(2026, 12, 20, 14, 30, tzinfo=UTC)

    try:
        raise RuntimeError("Lease renewal failed")
    except RuntimeError:
        record = logging.LogRecord(
            name="app.test",
            level=logging.ERROR,
            pathname=__file__,
            lineno=1,
            msg="Worker execution failed",
            args=(),
            exc_info=sys.exc_info(),
        )

    record.created = reference_time.timestamp()

    output = JsonFormatter().format(record)
    data = json.loads(output)

    assert data["timestamp"] == reference_time.isoformat()
    assert data["level"] == "ERROR"
    assert data["logger"] == "app.test"
    assert data["message"] == "Worker execution failed"

    assert "Traceback (most recent call last):" in data["exception"]
    assert "test_json_formatter_includes_exception" in data["exception"]
    assert "RuntimeError: Lease renewal failed" in data["exception"]

    assert len(output.splitlines()) == 1


def test_configure_logging_does_not_duplicate_handlers(monkeypatch, capsys):
    root_logger = logging.getLogger()
    original_level = root_logger.level

    monkeypatch.setattr(root_logger, "handlers", [])

    try:
        configure_logging()
        configure_logging()

        json_handlers = [
            handler
            for handler in root_logger.handlers
            if isinstance(handler.formatter, JsonFormatter)
        ]

        assert len(json_handlers) == 1
        assert root_logger.level == logging.INFO

        handler = json_handlers[0]
        assert isinstance(handler, logging.StreamHandler)
        assert handler.stream is sys.stdout

        root_logger.info("Configured once")

        captured = capsys.readouterr()
        lines = captured.out.splitlines()

        assert len(lines) == 1

        data = json.loads(lines[0])

        assert data["message"] == "Configured once"
        assert data["level"] == "INFO"
    finally:
        for handler in root_logger.handlers[:]:
            root_logger.removeHandler(handler)
            handler.close()

        root_logger.setLevel(original_level)


def test_json_formatter_preserves_job_claim_fields():
    reference_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    job_id = "550e8400-e29b-41d4-a716-446655440000"
    execution_token = "550e8400-e29b-41d4-a716-446655440001"

    logger = logging.getLogger("app.worker.tasks")

    record = logger.makeRecord(
        name=logger.name,
        level=logging.INFO,
        fn=__file__,
        lno=1,
        msg="job_claimed",
        args=(),
        exc_info=None,
        extra={
            "job_id": job_id,
            "execution_token": execution_token,
            "attempt_number": 2,
        },
    )
    record.created = reference_time.timestamp()

    data = json.loads(JsonFormatter().format(record))

    assert data == {
        "timestamp": reference_time.isoformat(),
        "level": "INFO",
        "logger": "app.worker.tasks",
        "message": "job_claimed",
        "job_id": job_id,
        "execution_token": execution_token,
        "attempt_number": 2,
    }

    assert type(data["attempt_number"]) is int


@pytest.mark.parametrize(
    ("event", "event_fields"),
    [
        pytest.param(
            "job_completed",
            {
                "total_items": 3,
                "succeeded_items": 2,
                "failed_items": 1,
            },
            id="completion",
        ),
        pytest.param(
            "job_retry_scheduled",
            {
                "error_type": "TimeoutError",
                "next_attempt_at": "2026-12-21T14:30:30+00:00",
            },
            id="retry",
        ),
        pytest.param(
            "job_failed",
            {
                "error_type": "RuntimeError",
                "retryable": False,
            },
            id="permanent-failure",
        ),
        pytest.param(
            "job_failed",
            {
                "error_type": "TimeoutError",
                "retryable": True,
            },
            id="retryable-failure",
        ),
    ],
)
def test_json_formatter_preserves_job_transition_fields(event, event_fields):
    reference_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    logger = logging.getLogger("app.services.job_execution_service")

    fields = {
        "job_id": "550e8400-e29b-41d4-a716-446655440000",
        "execution_token": "550e8400-e29b-41d4-a716-446655440001",
        "attempt_number": 2,
        **event_fields,
    }

    record = logger.makeRecord(
        name=logger.name,
        level=logging.INFO,
        fn=__file__,
        lno=1,
        msg=event,
        args=(),
        exc_info=None,
        extra=fields,
    )
    record.created = reference_time.timestamp()

    data = json.loads(JsonFormatter().format(record))

    assert data == {
        "timestamp": reference_time.isoformat(),
        "level": "INFO",
        "logger": logger.name,
        "message": event,
        **fields,
    }

    for field, value in fields.items():
        assert type(data[field]) is type(value)


@pytest.mark.parametrize(
    ("event", "job_status"),
    [
        pytest.param("job_lease_expired", "RETRYING", id="recovery-retry"),
        pytest.param("job_lease_expired", "FAILED", id="recovery-failed"),
        pytest.param("job_redispatched", "QUEUED", id="redispatched"),
    ],
)
def test_json_formatter_preserves_recovery_status(event, job_status):
    reference_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    logger = logging.getLogger("app.services.job_recovery_service")

    fields: dict[str, object] = {
        "job_id": "550e8400-e29b-41d4-a716-446655440000",
        "job_status": job_status,
    }

    if event == "job_lease_expired":
        fields.update(
            {
                "execution_token": "550e8400-e29b-41d4-a716-446655440001",
                "attempt_number": 1,
                "error_type": "WORKER_LOST",
            }
        )

    record = logger.makeRecord(
        name=logger.name,
        level=logging.INFO,
        fn=__file__,
        lno=1,
        msg=event,
        args=(),
        exc_info=None,
        extra=fields,
    )
    record.created = reference_time.timestamp()

    data = json.loads(JsonFormatter().format(record))

    assert data == {
        "timestamp": reference_time.isoformat(),
        "level": "INFO",
        "logger": logger.name,
        "message": event,
        **fields,
    }

    assert type(data["job_status"]) is str


@pytest.mark.parametrize(
    ("event", "level", "error_fields"),
    [
        pytest.param(
            "outbox_message_published",
            logging.INFO,
            {},
            id="published",
        ),
        pytest.param(
            "outbox_message_publish_failed",
            logging.WARNING,
            {"error_type": "OperationalError"},
            id="publication-failed",
        ),
    ],
)
def test_json_formatter_preserves_outbox_fields(event, level, error_fields):
    reference_time = datetime(2026, 12, 21, 14, 30, tzinfo=UTC)
    logger = logging.getLogger("app.services.outbox_publisher")

    fields = {
        "job_id": "550e8400-e29b-41d4-a716-446655440000",
        "outbox_message_id": "550e8400-e29b-41d4-a716-446655440001",
        **error_fields,
    }

    record = logger.makeRecord(
        name=logger.name,
        level=level,
        fn=__file__,
        lno=1,
        msg=event,
        args=(),
        exc_info=None,
        extra=fields,
    )
    record.created = reference_time.timestamp()

    data = json.loads(JsonFormatter().format(record))

    assert data == {
        "timestamp": reference_time.isoformat(),
        "level": logging.getLevelName(level),
        "logger": logger.name,
        "message": event,
        **fields,
    }

    assert type(data["job_id"]) is str
    assert type(data["outbox_message_id"]) is str
