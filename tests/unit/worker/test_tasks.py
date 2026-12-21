import asyncio
import logging
import uuid
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, call, patch

import pytest
from sqlalchemy.exc import SQLAlchemyError

from app.db.session import DBSession
from app.domain.exceptions import ExecutionOwnershipLost
from app.worker.celery_app import celery_app
from app.worker.tasks import (
    LEASE_DURATION,
    OUTBOX_BATCH_SIZE,
    _execute_job_with_github,
    _execute_job_with_heartbeat,
    process_job,
    run_expired_job_recovery_batch,
    run_outbox_publisher_batch,
    run_stale_queued_job_redispatch_batch,
)


def test_run_outbox_publisher_batch_is_registered():
    assert run_outbox_publisher_batch.name == "run_outbox_publisher_batch"
    assert "run_outbox_publisher_batch" in celery_app.tasks


def test_run_outbox_publisher_batch_calls_publisher_with_session_cutoff_and_limit():
    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        fake_session = session_factory_mock.return_value

        with patch("app.worker.tasks.publish_outbox_batch") as publish_mock:
            run_outbox_publisher_batch.run()

            called_db = publish_mock.call_args.kwargs["db"]
            called_cutoff = publish_mock.call_args.kwargs["cutoff"]
            called_limit = publish_mock.call_args.kwargs["limit"]

            assert called_db is fake_session
            assert called_cutoff.tzinfo is UTC
            assert called_limit == OUTBOX_BATCH_SIZE


def test_run_outbox_publisher_batch_closes_session_after_success():
    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        fake_session = session_factory_mock.return_value
        with patch("app.worker.tasks.publish_outbox_batch"):
            run_outbox_publisher_batch.run()

    fake_session.close.assert_called_once()


def test_run_outbox_publisher_batch_closes_session_and_propagates_service_error():
    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        fake_session = session_factory_mock.return_value
        with patch(
            "app.worker.tasks.publish_outbox_batch",
            side_effect=RuntimeError("publisher failed"),
        ):
            with pytest.raises(RuntimeError, match="publisher failed"):
                run_outbox_publisher_batch.run()

    fake_session.close.assert_called_once()


def test_run_outbox_publisher_batch_uses_separate_sessions():
    session_a = MagicMock()
    session_b = MagicMock()

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        session_factory_mock.side_effect = [session_a, session_b]

        with patch("app.worker.tasks.publish_outbox_batch") as publish_mock:
            for _ in range(2):
                run_outbox_publisher_batch.run()

            call_a = publish_mock.call_args_list[0]
            call_b = publish_mock.call_args_list[1]

            call_a_db = call_a.kwargs["db"]
            call_b_db = call_b.kwargs["db"]

    assert call_a_db is session_a
    assert call_b_db is session_b

    assert session_factory_mock.call_count == 2
    session_a.close.assert_called_once()
    session_b.close.assert_called_once()


def test_process_job_is_registered():
    assert process_job.name == "process_job"
    assert "process_job" in celery_app.tasks


def test_process_job_passes_uuid_to_claim_service():
    job_id = uuid.uuid4()

    parsed_job_id = str(job_id)

    with patch("app.worker.tasks.DBSession"):
        with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
            with patch(
                "app.worker.tasks._execute_job_with_github", new_callable=AsyncMock
            ):
                process_job.run(parsed_job_id)

            called_id = claim_mock.call_args.kwargs["job_id"]

            assert isinstance(called_id, uuid.UUID)
            assert called_id == job_id


def test_process_job_passes_utc_time_and_lease_duration():
    job_id = str(uuid.uuid4())
    fixed_time = datetime(2026, 10, 12, 12, 0, tzinfo=UTC)

    with patch("app.worker.tasks.datetime") as datetime_mock:
        datetime_mock.now.return_value = fixed_time

        with patch("app.worker.tasks.DBSession"):
            with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
                with patch(
                    "app.worker.tasks._execute_job_with_github", new_callable=AsyncMock
                ):
                    process_job.run(job_id)

    called_claim_time = claim_mock.call_args.kwargs["claim_time"]
    called_lease_duration = claim_mock.call_args.kwargs["lease_duration"]

    datetime_mock.now.assert_called_once_with(UTC)

    assert called_claim_time == fixed_time
    assert called_claim_time.tzinfo is UTC
    assert called_lease_duration == timedelta(minutes=10)


def test_process_job_unsuccessful_claim_returns_normally():
    job_id = str(uuid.uuid4())

    with patch("app.worker.tasks.DBSession"):
        with patch(
            "app.worker.tasks.claim_job_for_execution", return_value=None
        ) as claim_mock:
            with patch(
                "app.worker.tasks._execute_job_with_github", new_callable=AsyncMock
            ) as execute_mock:
                with patch("app.worker.tasks.handle_claimed_job_error") as handler_mock:
                    process_job.run(job_id)

    claim_mock.assert_called_once()
    execute_mock.assert_not_called()
    handler_mock.assert_not_called()


def test_process_job_closes_session_after_success():
    job_id = str(uuid.uuid4())

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        fake_session = session_factory_mock.return_value
        with patch("app.worker.tasks.claim_job_for_execution"):
            with patch(
                "app.worker.tasks._execute_job_with_github", new_callable=AsyncMock
            ):
                process_job.run(job_id)

        fake_session.close.assert_called_once()


def test_process_job_closes_session_and_propagates_service_error():
    job_id = str(uuid.uuid4())

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        fake_session = session_factory_mock.return_value

        with patch(
            "app.worker.tasks.claim_job_for_execution",
            side_effect=RuntimeError("claim failed"),
        ):
            with patch("app.worker.tasks.handle_claimed_job_error") as handler_mock:
                with pytest.raises(RuntimeError, match="claim failed"):
                    process_job.run(job_id)

    fake_session.close.assert_called_once()
    handler_mock.assert_not_called()


def test_process_job_rejects_invalid_uuid_before_opening_session():
    job_id = "invalid_uuid"

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        with pytest.raises(ValueError):
            process_job.run(job_id)

    session_factory_mock.assert_not_called()


def test_process_job_uses_separate_sessions():

    session_a = MagicMock()
    session_b = MagicMock()

    job_id = str(uuid.uuid4())

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        session_factory_mock.side_effect = [session_a, session_b]

        with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
            with patch(
                "app.worker.tasks._execute_job_with_github", new_callable=AsyncMock
            ):
                for _ in range(2):
                    process_job.run(job_id)

                call_a = claim_mock.call_args_list[0]
                call_b = claim_mock.call_args_list[1]

                call_a_db = call_a.kwargs["db"]
                call_b_db = call_b.kwargs["db"]

                assert call_a_db is session_a
                assert call_b_db is session_b

    assert session_factory_mock.call_count == 2
    session_a.close.assert_called_once()
    session_b.close.assert_called_once()


def test_process_job_uses_fresh_claim_time_per_invocation():
    job_id = str(uuid.uuid4())

    time_a = datetime(2026, 10, 12, 12, 0, tzinfo=UTC)
    time_b = datetime(2026, 10, 12, 12, 5, tzinfo=UTC)

    with patch("app.worker.tasks.datetime") as datetime_mock:
        datetime_mock.now.side_effect = [time_a, time_b]

        with patch("app.worker.tasks.DBSession"):
            with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
                with patch(
                    "app.worker.tasks._execute_job_with_github", new_callable=AsyncMock
                ):
                    process_job.run(job_id)
                    process_job.run(job_id)

    first_call = claim_mock.call_args_list[0]
    second_call = claim_mock.call_args_list[1]

    assert first_call.kwargs["claim_time"] == time_a
    assert second_call.kwargs["claim_time"] == time_b

    assert datetime_mock.now.call_count == 2


def test_process_job_successful_claim_calls_execution_service():
    job_id = str(uuid.uuid4())
    execution_token = uuid.uuid4()

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
            claim_mock.return_value.execution_token = execution_token
            with patch(
                "app.worker.tasks._execute_job_with_github", new_callable=AsyncMock
            ) as execute_mock:
                with patch("app.worker.tasks.handle_claimed_job_error") as handler_mock:
                    process_job.run(job_id)

    execute_mock.assert_awaited_once()
    handler_mock.assert_not_called()

    called_kwargs = execute_mock.call_args.kwargs

    assert called_kwargs["execution_token"] == execution_token
    assert called_kwargs["db"] is session_factory_mock.return_value
    assert called_kwargs["job_id"] == uuid.UUID(job_id)


@pytest.mark.parametrize(
    "execution_result",
    [
        pytest.param(True, id="successful"),
        pytest.param(False, id="failed"),
    ],
)
def test_process_job_closes_session_after_execution(execution_result):
    job_id = str(uuid.uuid4())
    execution_token = uuid.uuid4()

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
            claim_mock.return_value.execution_token = execution_token
            with patch("app.worker.tasks.github_client_context") as client_mock:
                with patch(
                    "app.worker.tasks.execute_claimed_job_async",
                    new_callable=AsyncMock,
                    return_value=execution_result,
                ) as execute_mock:
                    process_job.run(job_id)

    session_factory_mock.return_value.close.assert_called_once()
    execute_mock.assert_called_once()
    client_mock.return_value.__aexit__.assert_called_once()


def test_process_job_closes_session_and_handles_execution_error():
    job_id = str(uuid.uuid4())
    execution_token = uuid.uuid4()
    execution_error = RuntimeError("execution failed")

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
            claim_mock.return_value.execution_token = execution_token
            with patch("app.worker.tasks.github_client_context"):
                with patch(
                    "app.worker.tasks.execute_claimed_job_async",
                    new_callable=AsyncMock,
                    side_effect=execution_error,
                ) as execute_mock:
                    with patch(
                        "app.worker.tasks.handle_claimed_job_error",
                        return_value=True,
                    ) as handler_mock:
                        process_job.run(job_id)

    execute_mock.assert_called_once()
    handler_mock.assert_called_once()

    kwargs = handler_mock.call_args.kwargs

    assert kwargs["db"] is session_factory_mock.return_value
    assert kwargs["job_id"] == uuid.UUID(job_id)
    assert kwargs["execution_token"] == execution_token
    assert kwargs["error"] is execution_error
    assert kwargs["failed_at"].tzinfo is UTC

    session_factory_mock.return_value.close.assert_called_once()


def test_process_job_returns_normally_when_error_handler_rejects_ownership():
    job_id = str(uuid.uuid4())
    execution_token = uuid.uuid4()
    execution_error = RuntimeError("execution failed")

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
            claim_mock.return_value.execution_token = execution_token
            with patch("app.worker.tasks.github_client_context"):
                with patch(
                    "app.worker.tasks.execute_claimed_job_async",
                    new_callable=AsyncMock,
                    side_effect=execution_error,
                ):
                    with patch(
                        "app.worker.tasks.handle_claimed_job_error", return_value=False
                    ) as handler_mock:
                        process_job.run(job_id)

    handler_mock.assert_called_once()
    assert handler_mock.return_value is False
    session_factory_mock.return_value.close.assert_called_once()

    assert handler_mock.call_args.kwargs["error"] is execution_error


def test_process_job_propagates_error_handler_exception_and_closes_session():
    job_id = str(uuid.uuid4())
    execution_token = uuid.uuid4()
    execution_error = RuntimeError("execution failed")
    handler_error = RuntimeError("error handling failed")

    with patch("app.worker.tasks.DBSession") as session_factory_mock:
        with patch("app.worker.tasks.claim_job_for_execution") as claim_mock:
            claim_mock.return_value.execution_token = execution_token
            with patch("app.worker.tasks.github_client_context"):
                with patch(
                    "app.worker.tasks.execute_claimed_job_async",
                    new_callable=AsyncMock,
                    side_effect=execution_error,
                ):
                    with patch(
                        "app.worker.tasks.handle_claimed_job_error",
                        side_effect=handler_error,
                    ) as handler_mock:
                        with pytest.raises(
                            RuntimeError, match="error handling failed"
                        ) as exc_info:
                            process_job.run(job_id)

    assert exc_info.value is handler_error

    handler_mock.assert_called_once()
    assert handler_mock.call_args.kwargs["error"] is execution_error

    session_factory_mock.return_value.close.assert_called_once()


@pytest.mark.parametrize(
    "token",
    [
        pytest.param("test-token-123", id="token"),
        pytest.param(None, id="none"),
    ],
)
def test_execute_job_with_github_passes_configured_token(token):
    with patch("app.worker.tasks.settings") as settings_mock:
        settings_mock.github_token = token
        with patch("app.worker.tasks.github_client_context") as client_mock:
            with patch(
                "app.worker.tasks.execute_claimed_job_async", new_callable=AsyncMock
            ) as execute_mock:
                db = MagicMock()
                job_id = uuid.uuid4()
                execution_token = uuid.uuid4()

                asyncio.run(
                    _execute_job_with_github(
                        db=db,
                        job_id=job_id,
                        execution_token=execution_token,
                    )
                )

                client_mock.assert_called_once_with(token=token)
                execute_mock.assert_awaited_once()


def test_execute_job_with_heartbeat_runs_both_tasks(monkeypatch):
    db = MagicMock()
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()

    async def scenario():
        execution_started = asyncio.Event()
        heartbeat_started = asyncio.Event()
        release_heartbeat = asyncio.Event()

        async def fake_execution(**_kwargs):
            execution_started.set()
            await heartbeat_started.wait()

        async def fake_heartbeat(**_kwargs):
            heartbeat_started.set()
            await execution_started.wait()
            await release_heartbeat.wait()

        execution_mock = AsyncMock(side_effect=fake_execution)
        heartbeat_mock = AsyncMock(side_effect=fake_heartbeat)

        monkeypatch.setattr(
            "app.worker.tasks._execute_job_with_github",
            execution_mock,
        )

        monkeypatch.setattr(
            "app.worker.tasks.run_job_heartbeat",
            heartbeat_mock,
        )

        await asyncio.wait_for(
            _execute_job_with_heartbeat(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
            ),
            timeout=5,
        )

        assert execution_started.is_set()
        assert heartbeat_started.is_set()

        execution_mock.assert_awaited_once_with(
            db=db,
            job_id=job_id,
            execution_token=execution_token,
        )

        heartbeat_mock.assert_awaited_once_with(
            job_id=job_id,
            execution_token=execution_token,
            session_factory=DBSession,
            lease_duration=LEASE_DURATION,
            renewal_interval=60.0,
        )

    asyncio.run(scenario())


def test_execute_job_with_heartbeat_cancels_heartbeat_on_success(monkeypatch):
    db = MagicMock()
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()

    async def scenario():
        heartbeat_started = asyncio.Event()
        heartbeat_cancelled = asyncio.Event()
        heartbeat_cleaned_up = asyncio.Event()
        release_heartbeat = asyncio.Event()

        async def fake_execution(**_kwargs):
            await heartbeat_started.wait()

        async def fake_heartbeat(**_kwargs):
            heartbeat_started.set()

            try:
                await release_heartbeat.wait()
            except asyncio.CancelledError:
                heartbeat_cancelled.set()
                raise
            finally:
                await asyncio.sleep(0)
                heartbeat_cleaned_up.set()

        execution_mock = AsyncMock(side_effect=fake_execution)
        heartbeat_mock = AsyncMock(side_effect=fake_heartbeat)

        monkeypatch.setattr(
            "app.worker.tasks._execute_job_with_github",
            execution_mock,
        )

        monkeypatch.setattr(
            "app.worker.tasks.run_job_heartbeat",
            heartbeat_mock,
        )

        await asyncio.wait_for(
            _execute_job_with_heartbeat(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
            ),
            timeout=5,
        )

        assert heartbeat_started.is_set()
        assert heartbeat_cancelled.is_set()
        assert heartbeat_cleaned_up.is_set()

        execution_mock.assert_awaited_once()
        heartbeat_mock.assert_awaited_once()

    asyncio.run(scenario())


def test_execute_job_with_heartbeat_cancels_heartbeat_on_execution_error(
    monkeypatch,
):
    db = MagicMock()
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    error = RuntimeError("Execution failed")

    async def scenario():
        heartbeat_started = asyncio.Event()
        heartbeat_cancelled = asyncio.Event()
        heartbeat_cleaned_up = asyncio.Event()
        release_heartbeat = asyncio.Event()

        async def fake_execution(**_kwargs):
            await heartbeat_started.wait()
            raise error

        async def fake_heartbeat(**_kwargs):
            heartbeat_started.set()

            try:
                await release_heartbeat.wait()
            except asyncio.CancelledError:
                heartbeat_cancelled.set()
                raise
            finally:
                await asyncio.sleep(0)
                heartbeat_cleaned_up.set()

        execution_mock = AsyncMock(side_effect=fake_execution)
        heartbeat_mock = AsyncMock(side_effect=fake_heartbeat)

        monkeypatch.setattr(
            "app.worker.tasks._execute_job_with_github",
            execution_mock,
        )

        monkeypatch.setattr(
            "app.worker.tasks.run_job_heartbeat",
            heartbeat_mock,
        )

        with pytest.raises(RuntimeError) as exc_info:
            await asyncio.wait_for(
                _execute_job_with_heartbeat(
                    db=db,
                    job_id=job_id,
                    execution_token=execution_token,
                ),
                timeout=5,
            )

        assert exc_info.value is error

        assert heartbeat_started.is_set()
        assert heartbeat_cancelled.is_set()
        assert heartbeat_cleaned_up.is_set()

        execution_mock.assert_awaited_once()
        heartbeat_mock.assert_awaited_once()

    asyncio.run(scenario())


def test_execute_job_with_heartbeat_cancels_execution_on_ownership_loss(
    monkeypatch,
):
    db = MagicMock()
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    error = ExecutionOwnershipLost()

    async def scenario():
        execution_started = asyncio.Event()
        execution_cancelled = asyncio.Event()
        execution_cleaned_up = asyncio.Event()
        release_execution = asyncio.Event()

        async def fake_execution(**_kwargs):
            execution_started.set()

            try:
                await release_execution.wait()
            except asyncio.CancelledError:
                execution_cancelled.set()
                raise
            finally:
                await asyncio.sleep(0)
                execution_cleaned_up.set()

        async def fake_heartbeat(**_kwargs):
            await execution_started.wait()
            raise error

        execution_mock = AsyncMock(side_effect=fake_execution)
        heartbeat_mock = AsyncMock(side_effect=fake_heartbeat)

        monkeypatch.setattr(
            "app.worker.tasks._execute_job_with_github",
            execution_mock,
        )

        monkeypatch.setattr(
            "app.worker.tasks.run_job_heartbeat",
            heartbeat_mock,
        )

        with pytest.raises(ExecutionOwnershipLost) as exc_info:
            await asyncio.wait_for(
                _execute_job_with_heartbeat(
                    db=db,
                    job_id=job_id,
                    execution_token=execution_token,
                ),
                timeout=5,
            )

        assert exc_info.value is error

        assert execution_started.is_set()
        assert execution_cancelled.is_set()
        assert execution_cleaned_up.is_set()

        execution_mock.assert_awaited_once()
        heartbeat_mock.assert_awaited_once()

    asyncio.run(scenario())


def test_execute_job_with_heartbeat_cancels_execution_on_heartbeat_error(
    monkeypatch,
):
    db = MagicMock()
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    error = SQLAlchemyError("Lease renewal failed")

    async def scenario():
        execution_started = asyncio.Event()
        execution_cancelled = asyncio.Event()
        execution_cleaned_up = asyncio.Event()
        release_execution = asyncio.Event()

        async def fake_execution(**_kwargs):
            execution_started.set()

            try:
                await release_execution.wait()
            except asyncio.CancelledError:
                execution_cancelled.set()
                raise
            finally:
                await asyncio.sleep(0)
                execution_cleaned_up.set()

        async def fake_heartbeat(**_kwargs):
            await execution_started.wait()
            raise error

        execution_mock = AsyncMock(side_effect=fake_execution)
        heartbeat_mock = AsyncMock(side_effect=fake_heartbeat)

        monkeypatch.setattr(
            "app.worker.tasks._execute_job_with_github",
            execution_mock,
        )

        monkeypatch.setattr(
            "app.worker.tasks.run_job_heartbeat",
            heartbeat_mock,
        )

        with pytest.raises(SQLAlchemyError) as exc_info:
            await asyncio.wait_for(
                _execute_job_with_heartbeat(
                    db=db,
                    job_id=job_id,
                    execution_token=execution_token,
                ),
                timeout=5,
            )

        assert exc_info.value is error

        assert execution_started.is_set()
        assert execution_cancelled.is_set()
        assert execution_cleaned_up.is_set()

        execution_mock.assert_awaited_once()
        heartbeat_mock.assert_awaited_once()

    asyncio.run(scenario())


def test_execute_job_with_heartbeat_cleans_up_on_cancellation(monkeypatch):
    db = MagicMock()
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()

    async def scenario():
        execution_started = asyncio.Event()
        execution_cancelled = asyncio.Event()
        execution_cleaned_up = asyncio.Event()

        heartbeat_started = asyncio.Event()
        heartbeat_cancelled = asyncio.Event()
        heartbeat_cleaned_up = asyncio.Event()

        release_tasks = asyncio.Event()

        async def fake_execution(**_kwargs):
            execution_started.set()

            try:
                await release_tasks.wait()
            except asyncio.CancelledError:
                execution_cancelled.set()
                raise
            finally:
                await asyncio.sleep(0)
                execution_cleaned_up.set()

        async def fake_heartbeat(**_kwargs):
            heartbeat_started.set()

            try:
                await release_tasks.wait()
            except asyncio.CancelledError:
                heartbeat_cancelled.set()
                raise
            finally:
                await asyncio.sleep(0)
                heartbeat_cleaned_up.set()

        execution_mock = AsyncMock(side_effect=fake_execution)
        heartbeat_mock = AsyncMock(side_effect=fake_heartbeat)

        monkeypatch.setattr(
            "app.worker.tasks._execute_job_with_github",
            execution_mock,
        )

        monkeypatch.setattr(
            "app.worker.tasks.run_job_heartbeat",
            heartbeat_mock,
        )

        coordinator_task = asyncio.create_task(
            _execute_job_with_heartbeat(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
            )
        )

        await asyncio.wait_for(execution_started.wait(), timeout=5)
        await asyncio.wait_for(heartbeat_started.wait(), timeout=5)

        coordinator_task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(coordinator_task, timeout=5)

        assert coordinator_task.cancelled()

        assert execution_cancelled.is_set()
        assert execution_cleaned_up.is_set()

        assert heartbeat_cancelled.is_set()
        assert heartbeat_cleaned_up.is_set()

        execution_mock.assert_awaited_once()
        heartbeat_mock.assert_awaited_once()

    asyncio.run(scenario())


def test_execute_job_with_heartbeat_prioritizes_success_over_ownership_loss(
    monkeypatch,
):
    db = MagicMock()
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()

    async def scenario():
        execution_started = asyncio.Event()
        heartbeat_started = asyncio.Event()
        release_tasks = asyncio.Event()
        execution_completed = asyncio.Event()
        heartbeat_rejected = asyncio.Event()

        async def fake_execution(**_kwargs):
            execution_started.set()
            await release_tasks.wait()
            execution_completed.set()

        async def fake_heartbeat(**_kwargs):
            heartbeat_started.set()
            await release_tasks.wait()
            heartbeat_rejected.set()
            raise ExecutionOwnershipLost()

        execution_mock = AsyncMock(side_effect=fake_execution)
        heartbeat_mock = AsyncMock(side_effect=fake_heartbeat)

        monkeypatch.setattr(
            "app.worker.tasks._execute_job_with_github",
            execution_mock,
        )

        monkeypatch.setattr(
            "app.worker.tasks.run_job_heartbeat",
            heartbeat_mock,
        )

        coordinator_task = asyncio.create_task(
            _execute_job_with_heartbeat(
                db=db,
                job_id=job_id,
                execution_token=execution_token,
            )
        )

        await asyncio.wait_for(execution_started.wait(), timeout=5)
        await asyncio.wait_for(heartbeat_started.wait(), timeout=5)

        release_tasks.set()

        await asyncio.wait_for(coordinator_task, timeout=5)

        assert execution_completed.is_set()
        assert heartbeat_rejected.is_set()

        execution_mock.assert_awaited_once()
        heartbeat_mock.assert_awaited_once()

    asyncio.run(scenario())


def test_process_job_skips_error_handler_on_ownership_loss(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()

    db = MagicMock()
    claim = MagicMock(execution_token=execution_token)

    session_factory_mock = MagicMock(return_value=db)
    claim_mock = MagicMock(return_value=claim)
    execution_mock = AsyncMock(side_effect=ExecutionOwnershipLost())
    error_handler_mock = MagicMock()

    monkeypatch.setattr(
        "app.worker.tasks.DBSession",
        session_factory_mock,
    )

    monkeypatch.setattr(
        "app.worker.tasks.claim_job_for_execution",
        claim_mock,
    )

    monkeypatch.setattr(
        "app.worker.tasks._execute_job_with_heartbeat",
        execution_mock,
    )

    monkeypatch.setattr(
        "app.worker.tasks.handle_claimed_job_error",
        error_handler_mock,
    )

    process_job(str(job_id))

    session_factory_mock.assert_called_once_with()
    claim_mock.assert_called_once()

    execution_mock.assert_awaited_once_with(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
    )

    error_handler_mock.assert_not_called()
    db.close.assert_called_once_with()


def test_process_job_handles_heartbeat_database_error(monkeypatch):
    job_id = uuid.uuid4()
    execution_token = uuid.uuid4()
    current_time = datetime(2026, 12, 10, 14, 30, tzinfo=UTC)
    error = SQLAlchemyError("Lease renewal failed")

    db = MagicMock()
    claim = MagicMock(execution_token=execution_token)

    session_factory_mock = MagicMock(return_value=db)
    claim_mock = MagicMock(return_value=claim)
    execution_mock = AsyncMock(side_effect=error)
    error_handler_mock = MagicMock()

    monkeypatch.setattr(
        "app.worker.tasks.DBSession",
        session_factory_mock,
    )

    monkeypatch.setattr(
        "app.worker.tasks.claim_job_for_execution",
        claim_mock,
    )

    monkeypatch.setattr(
        "app.worker.tasks._execute_job_with_heartbeat",
        execution_mock,
    )

    monkeypatch.setattr(
        "app.worker.tasks.handle_claimed_job_error",
        error_handler_mock,
    )

    datetime_mock = MagicMock()
    datetime_mock.now.return_value = current_time

    monkeypatch.setattr(
        "app.worker.tasks.datetime",
        datetime_mock,
    )

    process_job(str(job_id))

    session_factory_mock.assert_called_once_with()

    claim_mock.assert_called_once_with(
        db=db,
        job_id=job_id,
        claim_time=current_time,
        lease_duration=LEASE_DURATION,
    )

    execution_mock.assert_awaited_once_with(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
    )

    error_handler_mock.assert_called_once_with(
        db=db,
        job_id=job_id,
        execution_token=execution_token,
        error=error,
        failed_at=current_time,
    )

    db.close.assert_called_once_with()


def test_run_expired_job_recovery_batch_is_registered():
    assert run_expired_job_recovery_batch.name == "run_expired_job_recovery_batch"
    assert "run_expired_job_recovery_batch" in celery_app.tasks


def test_run_expired_job_recovery_batch_passes_correct_arguments(monkeypatch):
    current_time = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)

    recovery_mock = MagicMock(return_value=3)

    monkeypatch.setattr(
        "app.worker.tasks.recover_expired_jobs_batch",
        recovery_mock,
    )

    datetime_mock = MagicMock()
    datetime_mock.now.return_value = current_time

    monkeypatch.setattr(
        "app.worker.tasks.datetime",
        datetime_mock,
    )

    run_expired_job_recovery_batch()

    datetime_mock.now.assert_called_once_with(UTC)
    recovery_mock.assert_called_once_with(
        session_factory=DBSession, recovery_time=current_time, limit=100
    )


@pytest.mark.parametrize(
    "recovered_count",
    [
        pytest.param(0, id="no_jobs_recovered"),
        pytest.param(3, id="jobs_recovered"),
    ],
)
def test_run_expired_job_recovery_batch_returns_recovered_count(
    monkeypatch, recovered_count
):
    recovery_mock = MagicMock(return_value=recovered_count)

    monkeypatch.setattr(
        "app.worker.tasks.recover_expired_jobs_batch",
        recovery_mock,
    )

    result = run_expired_job_recovery_batch()

    assert result == recovered_count
    recovery_mock.assert_called_once()


def test_run_expired_job_recovery_batch_propagates_error(monkeypatch):
    error = SQLAlchemyError("Recovery failed")
    recovery_mock = MagicMock(side_effect=error)

    monkeypatch.setattr(
        "app.worker.tasks.recover_expired_jobs_batch",
        recovery_mock,
    )

    with pytest.raises(SQLAlchemyError) as exc_info:
        run_expired_job_recovery_batch()

    assert exc_info.value is error
    recovery_mock.assert_called_once()


def test_run_expired_job_recovery_batch_uses_fresh_timestamp(monkeypatch):
    first_time = datetime(2026, 12, 14, 14, 30, tzinfo=UTC)
    second_time = first_time + timedelta(minutes=1)

    recovery_mock = MagicMock(return_value=0)
    datetime_mock = MagicMock()
    datetime_mock.now.side_effect = [first_time, second_time]

    monkeypatch.setattr(
        "app.worker.tasks.recover_expired_jobs_batch",
        recovery_mock,
    )
    monkeypatch.setattr(
        "app.worker.tasks.datetime",
        datetime_mock,
    )

    run_expired_job_recovery_batch()
    run_expired_job_recovery_batch()

    assert datetime_mock.now.call_args_list == [call(UTC), call(UTC)]

    assert recovery_mock.call_args_list == [
        call(
            session_factory=DBSession,
            recovery_time=first_time,
            limit=100,
        ),
        call(
            session_factory=DBSession,
            recovery_time=second_time,
            limit=100,
        ),
    ]


def test_run_stale_queued_job_redispatch_batch_is_registered():
    assert (
        run_stale_queued_job_redispatch_batch.name
        == "run_stale_queued_job_redispatch_batch"
    )
    assert "run_stale_queued_job_redispatch_batch" in celery_app.tasks


@pytest.mark.parametrize(
    "redispatched_count",
    [
        pytest.param(0, id="no_jobs_redispatched"),
        pytest.param(3, id="jobs_redispatched"),
    ],
)
def test_run_stale_queued_job_redispatch_batch_calls_service(
    monkeypatch, redispatched_count
):
    reference_time = datetime(2026, 12, 17, 14, 30, tzinfo=UTC)

    datetime_mock = MagicMock()
    datetime_mock.now.return_value = reference_time
    service_mock = MagicMock(return_value=redispatched_count)

    monkeypatch.setattr(
        "app.worker.tasks.datetime",
        datetime_mock,
    )
    monkeypatch.setattr(
        "app.worker.tasks.redispatch_stale_queued_jobs_batch", service_mock
    )

    result = run_stale_queued_job_redispatch_batch()

    datetime_mock.now.assert_called_once_with(UTC)

    service_mock.assert_called_once_with(
        session_factory=DBSession,
        current_time=reference_time,
        stale_threshold=timedelta(minutes=5),
        limit=100,
    )

    assert result == redispatched_count


def test_run_stale_queued_job_redispatch_batch_propagates_error(monkeypatch):
    service_error = RuntimeError("Redispatch failed")
    service_mock = MagicMock(side_effect=service_error)

    monkeypatch.setattr(
        "app.worker.tasks.redispatch_stale_queued_jobs_batch",
        service_mock,
    )

    with pytest.raises(RuntimeError, match="Redispatch failed") as exc_info:
        run_stale_queued_job_redispatch_batch()

    assert exc_info.value is service_error
    service_mock.assert_called_once()


def test_run_stale_queued_job_redispatch_batch_uses_fresh_timestamp(monkeypatch):
    first_time = datetime(2026, 12, 17, 14, 30, tzinfo=UTC)
    second_time = first_time + timedelta(minutes=1)

    datetime_mock = MagicMock()
    datetime_mock.now.side_effect = [first_time, second_time]
    service_mock = MagicMock(return_value=0)

    monkeypatch.setattr(
        "app.worker.tasks.datetime",
        datetime_mock,
    )
    monkeypatch.setattr(
        "app.worker.tasks.redispatch_stale_queued_jobs_batch",
        service_mock,
    )

    run_stale_queued_job_redispatch_batch.run()
    run_stale_queued_job_redispatch_batch.run()

    assert datetime_mock.now.call_args_list == [call(UTC), call(UTC)]
    assert service_mock.call_args_list == [
        call(
            session_factory=DBSession,
            current_time=first_time,
            stale_threshold=timedelta(minutes=5),
            limit=100,
        ),
        call(
            session_factory=DBSession,
            current_time=second_time,
            stale_threshold=timedelta(minutes=5),
            limit=100,
        ),
    ]


def test_process_job_logs_successful_claim(caplog):
    job_id = str(uuid.uuid4())
    execution_token = uuid.uuid4()

    caplog.set_level(logging.INFO, logger="app.worker.tasks")

    with (
        patch("app.worker.tasks.DBSession"),
        patch("app.worker.tasks.claim_job_for_execution") as claim_mock,
        patch(
            "app.worker.tasks._execute_job_with_heartbeat",
            new_callable=AsyncMock,
        ) as execute_mock,
    ):
        claim_mock.return_value.execution_token = execution_token
        claim_mock.return_value.attempt_count = 2

        process_job.run(job_id)

        execute_mock.assert_awaited_once()

        claim_records = [
            record for record in caplog.records if record.getMessage() == "job_claimed"
        ]

        assert len(claim_records) == 1

        record = claim_records[0]
        fields = vars(record)

        assert record.levelno == logging.INFO
        assert fields["job_id"] == job_id
        assert fields["execution_token"] == str(execution_token)
        assert fields["attempt_number"] == 2


def test_process_job_logs_skipped_claim(caplog):
    job_id = str(uuid.uuid4())

    caplog.set_level(logging.INFO, logger="app.worker.tasks")

    with (
        patch("app.worker.tasks.DBSession"),
        patch("app.worker.tasks.claim_job_for_execution") as claim_mock,
        patch(
            "app.worker.tasks._execute_job_with_heartbeat",
            new_callable=AsyncMock,
        ) as execute_mock,
    ):
        claim_mock.return_value = None

        process_job.run(job_id)

        execute_mock.assert_not_called()

        claim_records = [
            record
            for record in caplog.records
            if record.getMessage() == "job_claim_skipped"
        ]

        assert len(claim_records) == 1

        record = claim_records[0]
        fields = vars(record)

        assert record.levelno == logging.INFO
        assert fields["job_id"] == job_id
        assert "execution_token" not in fields
        assert "attempt_number" not in fields
        assert not any(
            record.getMessage() == "job_claimed" for record in caplog.records
        )


def test_process_job_does_not_log_claim_events_on_claim_error(caplog):
    job_id = str(uuid.uuid4())

    caplog.set_level(logging.INFO, logger="app.worker.tasks")

    with (
        patch("app.worker.tasks.DBSession"),
        patch("app.worker.tasks.claim_job_for_execution") as claim_mock,
        patch(
            "app.worker.tasks._execute_job_with_heartbeat",
            new_callable=AsyncMock,
        ) as execute_mock,
    ):
        claim_mock.side_effect = RuntimeError("claim error")

        with pytest.raises(RuntimeError):
            process_job.run(job_id)

        execute_mock.assert_not_called()

        not_claimed_records = [
            record
            for record in caplog.records
            if record.getMessage() == "job_claim_skipped"
        ]

        assert not_claimed_records == []

        claimed_records = [
            record for record in caplog.records if record.getMessage() == "job_claimed"
        ]

        assert claimed_records == []


def test_process_job_does_not_log_success_when_token_missing(caplog):
    job_id = str(uuid.uuid4())

    caplog.set_level(logging.INFO, logger="app.worker.tasks")

    with (
        patch("app.worker.tasks.DBSession") as session_factory_mock,
        patch("app.worker.tasks.claim_job_for_execution") as claim_mock,
        patch(
            "app.worker.tasks._execute_job_with_heartbeat",
            new_callable=AsyncMock,
        ) as execute_mock,
        patch("app.worker.tasks.handle_claimed_job_error") as handler_mock,
    ):
        claim_mock.return_value.execution_token = None
        claim_mock.return_value.attempt_count = 1

        with pytest.raises(
            RuntimeError,
            match="claimed job is missing execution token",
        ):
            process_job.run(job_id)

    execute_mock.assert_not_called()
    handler_mock.assert_not_called()
    session_factory_mock.return_value.close.assert_called_once_with()

    claim_events = [
        record
        for record in caplog.records
        if record.name == "app.worker.tasks"
        and record.getMessage() in ("job_claimed", "job_claim_skipped")
    ]

    assert claim_events == []
