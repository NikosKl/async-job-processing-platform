import pytest
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError

from app.services.job_errors import classify_job_error


def test_classify_job_error_pool_timeout_is_retryable():
    error = SQLAlchemyTimeoutError("Connection pool time out")

    result = classify_job_error(error)

    assert result == "RETRYABLE"


def test_classify_job_error_invalidated_connection_is_retryable():
    error = DBAPIError(
        statement="SELECT 1",
        params=None,
        orig=Exception("Connection lost"),
        connection_invalidated=True,
    )

    result = classify_job_error(error)

    assert result == "RETRYABLE"


def test_classify_job_error_dbapi_error_without_invalidation_is_permanent():
    error = DBAPIError(
        statement="SELECT 1",
        params=None,
        orig=Exception("Database operation failed"),
        connection_invalidated=False,
    )

    result = classify_job_error(error)

    assert result == "PERMANENT"


def test_classify_job_error_integrity_error_is_permanent():
    error = IntegrityError(
        statement="SELECT 1",
        params=None,
        orig=Exception("Unique constraint violation"),
        connection_invalidated=False,
    )

    result = classify_job_error(error)

    assert result == "PERMANENT"


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(RuntimeError("Unexpected runtime error"), id="RuntimeError"),
        pytest.param(ValueError("Invalid value"), id="ValueError"),
    ],
)
def test_classify_job_error_unexpected_errors_are_permanent(error):

    result = classify_job_error(error)

    assert result == "PERMANENT"


def test_classify_job_error_builtin_timeout_is_permanent():
    error = TimeoutError("Operation timed out")

    result = classify_job_error(error)

    assert result == "PERMANENT"
