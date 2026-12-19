import asyncio
import logging
from asyncio import Semaphore
from collections.abc import AsyncGenerator, Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID

from app.domain.exceptions import GitHubRateLimitError, RepositoryAnalysisFailedError
from app.domain.repository_analysis import (
    RepositoryAnalysisFailure,
    RepositoryAnalysisItemInput,
    RepositoryAnalysisResult,
    RepositoryAnalysisSuccess,
)
from app.domain.repository_errors import classify_repository_error

logger = logging.getLogger(__name__)


class RepositoryProvider(Protocol):
    async def get_repository(
        self, owner: str, repository: str
    ) -> RepositoryAnalysisResult:
        pass


async def analyze_repositories(
    github_client: RepositoryProvider, items: list[RepositoryAnalysisItemInput]
) -> AsyncGenerator[tuple[UUID, RepositoryAnalysisResult]]:

    semaphore = asyncio.Semaphore(10)

    async def analyze_item(
        repo_input: RepositoryAnalysisItemInput,
    ) -> tuple[UUID, RepositoryAnalysisResult]:
        async with semaphore:
            repo_result = await github_client.get_repository(
                repo_input.owner, repo_input.repository
            )

        return repo_input.item_id, repo_result

    tasks = []

    try:
        for item in items:
            tasks.append(asyncio.create_task(analyze_item(item)))

        for completed_task in asyncio.as_completed(tasks):
            item_id, result = await completed_task
            yield item_id, result
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def analyze_repository_with_retries(
    provider: RepositoryProvider,
    repository: RepositoryAnalysisItemInput,
    semaphore: Semaphore,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> tuple[RepositoryAnalysisResult, int]:
    attempt_count = 0
    previous_rate_limit_wait: float | None = None

    for _ in range(3):
        attempt_count += 1

        try:
            async with semaphore:
                result = await provider.get_repository(
                    repository.owner, repository.repository
                )

            return result, attempt_count

        except Exception as error:
            classification = classify_repository_error(error)

            if classification is None:
                raise

            if classification == "PERMANENT" or attempt_count == 3:
                raise RepositoryAnalysisFailedError(attempt_count) from error

            if isinstance(error, GitHubRateLimitError):
                if previous_rate_limit_wait is None:
                    delay = error.retry_after_seconds
                else:
                    delay = max(error.retry_after_seconds, previous_rate_limit_wait * 2)

                previous_rate_limit_wait = delay
            else:
                delay = attempt_count

            expected_retry_at = datetime.now(UTC) + timedelta(seconds=delay)

            logger.info(
                "repository_retry_scheduled",
                extra={
                    "item_id": str(repository.item_id),
                    "repository": f"{repository.owner}/{repository.repository}",
                    "failed_attempt_number": attempt_count,
                    "next_attempt_number": attempt_count + 1,
                    "error_type": type(error).__name__,
                    "delay_seconds": delay,
                    "expected_retry_at": expected_retry_at.isoformat(),
                },
            )
            await sleep(delay)

    raise RuntimeError("Retry loop ended without a result or failure")


async def analyze_repositories_with_retries(
    provider: RepositoryProvider,
    items: list[RepositoryAnalysisItemInput],
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
) -> AsyncGenerator[tuple[UUID, RepositoryAnalysisSuccess | RepositoryAnalysisFailure]]:

    semaphore = asyncio.Semaphore(10)

    async def analyze_item(repository_item: RepositoryAnalysisItemInput):

        try:
            result, attempt_count = await analyze_repository_with_retries(
                provider, repository_item, semaphore, sleep
            )

            outcome_success = RepositoryAnalysisSuccess(
                attempt_count=attempt_count, result=result
            )

            return repository_item.item_id, outcome_success

        except RepositoryAnalysisFailedError as err:
            original_error = err.__cause__

            error = RepositoryAnalysisFailure(
                error_type=type(original_error).__name__,
                error_message=str(original_error),
                attempt_count=err.attempt_count,
            )

            return repository_item.item_id, error

    tasks = []

    try:
        for item in items:
            tasks.append(asyncio.create_task(analyze_item(item)))

        for task in asyncio.as_completed(tasks):
            item_id, outcome = await task
            yield item_id, outcome
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
