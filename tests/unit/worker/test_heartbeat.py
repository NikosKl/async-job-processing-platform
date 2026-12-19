import asyncio
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, call

import pytest
from sqlalchemy.exc import SQLAlchemyError

from app.domain.exceptions import ExecutionOwnershipLost
from app.worker.heartbeat import renew_job_lease_once, run_job_heartbeat


def test_renew_job_lease_once_succeeds(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    lease_duration = timedelta(minutes=10)
    current_time = datetime(2026, 12, 10, 14, 30, tzinfo=UTC)

    db = MagicMock()
    session_factory = MagicMock(return_value=db)
    renew_mock = MagicMock(return_value=True)

    monkeypatch.setattr("app.worker.heartbeat.renew_job_lease", renew_mock)

    datetime_mock = MagicMock()
    datetime_mock.now.return_value = current_time

    monkeypatch.setattr(
        "app.worker.heartbeat.datetime",
        datetime_mock,
    )

    renewed = renew_job_lease_once(
        job_id=job_id,
        execution_token=execution_token,
        session_factory=session_factory,
        lease_duration=lease_duration,
    )

    assert renewed is True

    session_factory.assert_called_once_with()
    renew_mock.assert_called_once_with(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
        current_time=current_time,
        lease_expires_at=current_time + lease_duration,
    )
    db.commit.assert_called_once_with()
    db.rollback.assert_not_called()
    db.close.assert_called_once_with()


def test_renew_job_lease_once_returns_false_when_renewal_rejected(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    lease_duration = timedelta(minutes=10)
    current_time = datetime(2026, 12, 10, 14, 30, tzinfo=UTC)

    db = MagicMock()
    session_factory = MagicMock(return_value=db)
    renew_mock = MagicMock(return_value=False)

    monkeypatch.setattr("app.worker.heartbeat.renew_job_lease", renew_mock)

    datetime_mock = MagicMock()
    datetime_mock.now.return_value = current_time

    monkeypatch.setattr(
        "app.worker.heartbeat.datetime",
        datetime_mock,
    )

    renewed = renew_job_lease_once(
        job_id=job_id,
        execution_token=execution_token,
        session_factory=session_factory,
        lease_duration=lease_duration,
    )

    assert renewed is False

    session_factory.assert_called_once_with()

    renew_mock.assert_called_once_with(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
        current_time=current_time,
        lease_expires_at=current_time + lease_duration,
    )

    db.commit.assert_not_called()
    db.rollback.assert_called_once_with()
    db.close.assert_called_once_with()


def test_renew_job_lease_once_rolls_back_on_database_error(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    lease_duration = timedelta(minutes=10)
    current_time = datetime(2026, 12, 10, 14, 30, tzinfo=UTC)

    db = MagicMock()
    session_factory = MagicMock(return_value=db)

    error = SQLAlchemyError("Database error")
    renew_mock = MagicMock(side_effect=error)

    monkeypatch.setattr(
        "app.worker.heartbeat.renew_job_lease",
        renew_mock,
    )

    datetime_mock = MagicMock()
    datetime_mock.now.return_value = current_time

    monkeypatch.setattr(
        "app.worker.heartbeat.datetime",
        datetime_mock,
    )

    with pytest.raises(SQLAlchemyError) as exc_info:
        renew_job_lease_once(
            job_id=job_id,
            execution_token=execution_token,
            session_factory=session_factory,
            lease_duration=lease_duration,
        )

    assert exc_info.value is error

    session_factory.assert_called_once_with()

    renew_mock.assert_called_once_with(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
        current_time=current_time,
        lease_expires_at=current_time + lease_duration,
    )

    db.commit.assert_not_called()
    db.rollback.assert_called_once_with()
    db.close.assert_called_once_with()


def test_run_job_heartbeat_renews_repeatedly(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    session_factory = MagicMock()
    lease_duration = timedelta(minutes=10)
    renewal_interval = 60.0

    renew_mock = MagicMock(return_value=True)

    monkeypatch.setattr(
        "app.worker.heartbeat.renew_job_lease_once",
        renew_mock,
    )

    sleep_mock = AsyncMock(side_effect=[None, None, asyncio.CancelledError()])

    monkeypatch.setattr(
        "app.worker.heartbeat.asyncio.sleep",
        sleep_mock,
    )

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            run_job_heartbeat(
                job_id=job_id,
                execution_token=execution_token,
                session_factory=session_factory,
                lease_duration=lease_duration,
                renewal_interval=renewal_interval,
            )
        )

    assert sleep_mock.await_count == 3
    assert renew_mock.call_count == 2

    sleep_mock.assert_has_awaits(
        [
            call(renewal_interval),
            call(renewal_interval),
            call(renewal_interval),
        ]
    )

    expected_call = call(
        job_id=job_id,
        execution_token=execution_token,
        session_factory=session_factory,
        lease_duration=lease_duration,
    )

    renew_mock.assert_has_calls([expected_call, expected_call])


def test_run_job_heartbeat_raises_when_ownership_lost(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    session_factory = MagicMock()
    lease_duration = timedelta(minutes=10)
    renewal_interval = 60.0

    renew_mock = MagicMock(return_value=False)

    monkeypatch.setattr(
        "app.worker.heartbeat.renew_job_lease_once",
        renew_mock,
    )

    sleep_mock = AsyncMock(return_value=None)

    monkeypatch.setattr(
        "app.worker.heartbeat.asyncio.sleep",
        sleep_mock,
    )

    with pytest.raises(ExecutionOwnershipLost):
        asyncio.run(
            run_job_heartbeat(
                job_id=job_id,
                execution_token=execution_token,
                session_factory=session_factory,
                lease_duration=lease_duration,
                renewal_interval=renewal_interval,
            )
        )

    sleep_mock.assert_awaited_once_with(renewal_interval)

    renew_mock.assert_called_once_with(
        job_id=job_id,
        execution_token=execution_token,
        session_factory=session_factory,
        lease_duration=lease_duration,
    )


def test_run_job_heartbeat_stops_on_cancellation(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    session_factory = MagicMock()
    lease_duration = timedelta(minutes=10)
    renewal_interval = 60.0

    renew_mock = MagicMock(return_value=True)

    monkeypatch.setattr(
        "app.worker.heartbeat.renew_job_lease_once",
        renew_mock,
    )

    async def scenario():
        second_sleep_started = asyncio.Event()
        release_sleep = asyncio.Event()
        sleep_count = 0

        async def fake_sleep(interval):
            nonlocal sleep_count
            sleep_count += 1

            assert interval == renewal_interval

            if sleep_count == 2:
                second_sleep_started.set()
                await release_sleep.wait()

        monkeypatch.setattr(
            "app.worker.heartbeat.asyncio.sleep",
            fake_sleep,
        )

        heartbeat_task = asyncio.create_task(
            run_job_heartbeat(
                job_id=job_id,
                execution_token=execution_token,
                session_factory=session_factory,
                lease_duration=lease_duration,
                renewal_interval=renewal_interval,
            )
        )

        await asyncio.wait_for(
            second_sleep_started.wait(),
            timeout=5,
        )

        heartbeat_task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await heartbeat_task

        assert heartbeat_task.cancelled()
        assert sleep_count == 2

    asyncio.run(scenario())

    renew_mock.assert_called_once_with(
        job_id=job_id,
        execution_token=execution_token,
        session_factory=session_factory,
        lease_duration=lease_duration,
    )


@pytest.mark.parametrize(
    ("renewal_interval", "lease_seconds"),
    [
        pytest.param(0.0, 600, id="zero_interval"),
        pytest.param(-1.0, 600, id="negative_interval"),
        pytest.param(60.0, 0, id="zero_lease_duration"),
        pytest.param(60.0, -1, id="negative_lease_duration"),
        pytest.param(600.0, 600, id="interval_equals_lease"),
        pytest.param(601.0, 600, id="interval_exceeds_lease"),
        pytest.param(float("nan"), 600, id="nan_interval"),
        pytest.param(float("inf"), 600, id="infinite_interval"),
    ],
)
def test_run_job_heartbeat_rejects_invalid_durations(
    monkeypatch,
    renewal_interval,
    lease_seconds,
):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    session_factory = MagicMock()
    lease_duration = timedelta(seconds=lease_seconds)

    renew_mock = MagicMock()
    sleep_mock = AsyncMock(
        side_effect=AssertionError("Invalid durations reached the heartbeat loop")
    )

    monkeypatch.setattr(
        "app.worker.heartbeat.renew_job_lease_once",
        renew_mock,
    )

    monkeypatch.setattr(
        "app.worker.heartbeat.asyncio.sleep",
        sleep_mock,
    )

    with pytest.raises(ValueError):
        asyncio.run(
            run_job_heartbeat(
                job_id=job_id,
                execution_token=execution_token,
                session_factory=session_factory,
                lease_duration=lease_duration,
                renewal_interval=renewal_interval,
            )
        )

    sleep_mock.assert_not_awaited()
    renew_mock.assert_not_called()
    session_factory.assert_not_called()


def test_run_job_heartbeat_propagates_database_error(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    session_factory = MagicMock()
    lease_duration = timedelta(minutes=10)
    renewal_interval = 60.0

    error = SQLAlchemyError("Lease renewal failed")
    renew_mock = MagicMock(side_effect=error)

    monkeypatch.setattr(
        "app.worker.heartbeat.renew_job_lease_once",
        renew_mock,
    )

    sleep_mock = AsyncMock(
        side_effect=[
            None,
            AssertionError("Unexpected subsequent renewal"),
        ],
    )

    monkeypatch.setattr(
        "app.worker.heartbeat.asyncio.sleep",
        sleep_mock,
    )

    with pytest.raises(SQLAlchemyError) as exc_info:
        asyncio.run(
            run_job_heartbeat(
                job_id=job_id,
                execution_token=execution_token,
                session_factory=session_factory,
                lease_duration=lease_duration,
                renewal_interval=renewal_interval,
            )
        )

    assert exc_info.value is error

    sleep_mock.assert_awaited_once_with(renewal_interval)

    renew_mock.assert_called_once_with(
        job_id=job_id,
        execution_token=execution_token,
        session_factory=session_factory,
        lease_duration=lease_duration,
    )


def test_renew_job_lease_once_rolls_back_on_commit_failure(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    lease_duration = timedelta(minutes=10)
    current_time = datetime(2026, 12, 10, 14, 30, tzinfo=UTC)

    db = MagicMock()
    session_factory = MagicMock(return_value=db)

    error = SQLAlchemyError("Commit failed")
    db.commit.side_effect = error

    renew_mock = MagicMock(return_value=True)

    monkeypatch.setattr(
        "app.worker.heartbeat.renew_job_lease",
        renew_mock,
    )

    datetime_mock = MagicMock()
    datetime_mock.now.return_value = current_time

    monkeypatch.setattr(
        "app.worker.heartbeat.datetime",
        datetime_mock,
    )

    with pytest.raises(SQLAlchemyError) as exc_info:
        renew_job_lease_once(
            job_id=job_id,
            execution_token=execution_token,
            session_factory=session_factory,
            lease_duration=lease_duration,
        )

    assert exc_info.value is error

    session_factory.assert_called_once_with()

    renew_mock.assert_called_once_with(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
        current_time=current_time,
        lease_expires_at=current_time + lease_duration,
    )

    db.commit.assert_called_once_with()
    db.rollback.assert_called_once_with()
    db.close.assert_called_once_with()
