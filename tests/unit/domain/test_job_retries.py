from datetime import UTC, datetime, timedelta, timezone

import pytest

from app.domain.job_retries import calculate_job_retry_at


def test_calculate_job_retry_at_first_attempt():
    failed_at = datetime(2026, 11, 30, 16, 30, tzinfo=UTC)

    result = calculate_job_retry_at(attempt_number=1, failed_at=failed_at)

    assert result == failed_at + timedelta(seconds=30)


def test_calculate_job_retry_at_second_attempt():
    failed_at = datetime(2026, 11, 30, 16, 30, tzinfo=UTC)

    result = calculate_job_retry_at(attempt_number=2, failed_at=failed_at)

    assert result == failed_at + timedelta(seconds=60)


def test_calculate_job_retry_at_third_attempt():
    failed_at = datetime(2026, 11, 30, 16, 30, tzinfo=UTC)

    result = calculate_job_retry_at(attempt_number=3, failed_at=failed_at)

    assert result is None


@pytest.mark.parametrize(
    "attempt_number",
    [
        pytest.param(-1, id="negative"),
        pytest.param(4, id="above-allowed"),
        pytest.param(0, id="zero"),
    ],
)
def test_calculate_job_retry_at_rejects_invalid_attempt_numbers(attempt_number):
    failed_at = datetime(2026, 11, 30, 16, 30, tzinfo=UTC)

    with pytest.raises(ValueError, match="Attempt number must be between 1 and 3"):
        calculate_job_retry_at(attempt_number=attempt_number, failed_at=failed_at)


def test_calculate_job_retry_at_rejects_naive_timestamp():
    failed_at = datetime(2026, 11, 30, 16, 30)

    with pytest.raises(ValueError, match="failed_at must be timezone-aware"):
        calculate_job_retry_at(attempt_number=1, failed_at=failed_at)


def test_calculate_job_retry_at_preserves_equivalent_retry_instants():
    first_failed_at = datetime(2026, 11, 30, 16, 30, tzinfo=UTC)

    second_failed_at = datetime(
        2026, 11, 30, 18, 30, tzinfo=timezone(timedelta(hours=2))
    )

    first_result = calculate_job_retry_at(attempt_number=1, failed_at=first_failed_at)
    second_result = calculate_job_retry_at(attempt_number=1, failed_at=second_failed_at)

    assert first_result == second_result
