import asyncio
from datetime import UTC, datetime, timedelta
from math import isfinite
from uuid import UUID

from sqlalchemy.orm import Session, sessionmaker

from app.domain.exceptions import ExecutionOwnershipLost
from app.repositories.job import renew_job_lease


def renew_job_lease_once(
    job_id: UUID,
    execution_token: UUID,
    session_factory: sessionmaker[Session],
    lease_duration: timedelta,
) -> bool:

    db = session_factory()

    try:
        current_time = datetime.now(UTC)
        lease_expires_at = current_time + lease_duration

        renewed = renew_job_lease(
            db=db,
            job_id=job_id,
            execution_token=execution_token,
            current_time=current_time,
            lease_expires_at=lease_expires_at,
        )

        if renewed:
            db.commit()
        else:
            db.rollback()

        return renewed
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()


async def run_job_heartbeat(
    job_id: UUID,
    execution_token: UUID,
    session_factory: sessionmaker[Session],
    lease_duration: timedelta,
    renewal_interval: float,
) -> None:

    if not isfinite(renewal_interval) or renewal_interval <= 0:
        raise ValueError("renewal_interval must be finite and greater than 0")

    if lease_duration.total_seconds() <= 0:
        raise ValueError("lease_duration must be greater than 0")

    if renewal_interval >= lease_duration.total_seconds():
        raise ValueError("renewal_interval must be shorter than lease_duration")

    while True:
        await asyncio.sleep(renewal_interval)

        renewed = await asyncio.to_thread(
            renew_job_lease_once,
            job_id=job_id,
            execution_token=execution_token,
            session_factory=session_factory,
            lease_duration=lease_duration,
        )

        if not renewed:
            raise ExecutionOwnershipLost()
