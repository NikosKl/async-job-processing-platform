import json
import logging
import sys
from datetime import UTC, datetime


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        log_data = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        extra_fields = (
            "item_id",
            "repository",
            "failed_attempt_number",
            "next_attempt_number",
            "error_type",
            "delay_seconds",
            "expected_retry_at",
            "job_id",
            "execution_token",
            "attempt_number",
            "next_attempt_at",
            "retryable",
            "total_items",
            "succeeded_items",
            "failed_items",
            "job_status",
            "outbox_message_id",
        )

        record_fields = vars(record)

        for field in extra_fields:
            if field in record_fields:
                log_data[field] = record_fields[field]

        if record.exc_info:
            log_data["exception"] = self.formatException(record.exc_info)

        return json.dumps(log_data)


def configure_logging() -> None:
    root_logger = logging.getLogger()
    root_logger.setLevel(logging.INFO)

    for handler in root_logger.handlers:
        if isinstance(handler.formatter, JsonFormatter):
            return

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter())
    root_logger.addHandler(handler)
