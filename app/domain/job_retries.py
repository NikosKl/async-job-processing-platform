from datetime import datetime, timedelta


def calculate_job_retry_at(
    attempt_number: int,
    failed_at: datetime,
) -> datetime | None:

    if attempt_number not in (1, 2, 3):
        raise ValueError("Attempt number must be between 1 and 3")
    if failed_at.tzinfo is None or failed_at.utcoffset() is None:
        raise ValueError("failed_at must be timezone-aware")

    if attempt_number == 3:
        return None

    if attempt_number == 1:
        return failed_at + timedelta(seconds=30)

    return failed_at + timedelta(seconds=60)
