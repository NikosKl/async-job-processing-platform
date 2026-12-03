from typing import Literal

from sqlalchemy.exc import DBAPIError
from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError


def classify_job_error(exception: Exception) -> Literal["RETRYABLE", "PERMANENT"]:

    if isinstance(exception, SQLAlchemyTimeoutError):
        return "RETRYABLE"
    if isinstance(exception, DBAPIError):
        if exception.connection_invalidated:
            return "RETRYABLE"
    return "PERMANENT"
