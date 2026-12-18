import json
import math
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated

import httpx
from pydantic import BaseModel, Field, StringConstraints, ValidationError

from app.domain.exceptions import (
    GitHubRateLimitError,
    GitHubUnavailableError,
    InvalidRepositoryResponseError,
    RepositoryUnavailableError,
)
from app.domain.repository_analysis import RepositoryAnalysisResult

Identifier = Annotated[
    str,
    StringConstraints(
        strict=True,
        min_length=1,
        strip_whitespace=True,
    ),
]


class GitHubOwnerResponse(BaseModel):
    login: Identifier


class GitHubRepositoryResponse(BaseModel):
    owner: GitHubOwnerResponse
    name: Identifier
    stargazers_count: int = Field(strict=True, ge=0)
    forks_count: int = Field(strict=True, ge=0)
    open_issues_count: int = Field(strict=True, ge=0)
    language: Identifier | None
    archived: bool = Field(strict=True)
    pushed_at: str | None = Field(strict=True)


def _resolve_github_redirect(
    response_url: httpx.URL,
    location: str | None,
) -> httpx.URL:

    if not location or any(char.isspace() for char in location):
        raise RepositoryUnavailableError("Invalid GitHub redirect location")

    try:
        location_url = httpx.URL(location)

        if (location_url.scheme or location.startswith("//")) and not location_url.host:
            raise RepositoryUnavailableError("Invalid GitHub redirect location")

        redirect_url = response_url.join(location)

        if (
            redirect_url.scheme != "https"
            or redirect_url.host != "api.github.com"
            or redirect_url.userinfo
            or redirect_url.port not in (None, 443)
        ):
            raise RepositoryUnavailableError(
                "GitHub redirect destination is not allowed"
            )

        return redirect_url

    except (ValueError, httpx.InvalidURL) as exc:
        raise RepositoryUnavailableError("Invalid GitHub redirect location") from exc


class GitHubClient:
    def __init__(self, client: httpx.AsyncClient, token: str | None = None) -> None:
        self._client = client
        self._token = token

    async def get_repository(
        self, owner: str, repository: str
    ) -> RepositoryAnalysisResult:

        url = f"https://api.github.com/repos/{owner}/{repository}"

        headers = {
            "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2026-03-10",
            "User-Agent": "async-job-processing-platform",
        }

        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"

        current_url = httpx.URL(url)
        redirect_count = 0

        while True:
            try:
                response = await self._client.get(
                    url=current_url,
                    headers=headers,
                    timeout=10.0,
                    follow_redirects=False,
                )
            except (httpx.TimeoutException, httpx.ConnectError) as exc:
                raise GitHubUnavailableError() from exc
            except httpx.RemoteProtocolError as exc:
                if str(exc).startswith("Invalid URL in location header:"):
                    raise RepositoryUnavailableError(
                        "Invalid GitHub redirect location"
                    ) from exc
                raise

            if response.status_code not in (301, 302, 303, 307, 308):
                break

            if redirect_count >= 3:
                raise RepositoryUnavailableError("GitHub redirect limit exceeded")

            current_url = _resolve_github_redirect(
                response.url,
                response.headers.get("Location"),
            )

            redirect_count += 1

        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code == 403:
                headers = exc.response.headers
                if (
                    "Retry-After" in headers
                    or headers.get("X-RateLimit-Remaining") == "0"
                ):
                    delay = _get_rate_limit_delay(exc.response, datetime.now(UTC))
                    raise GitHubRateLimitError(delay) from exc
                try:
                    data = exc.response.json()
                except ValueError:
                    data = None
                if isinstance(data, dict):
                    message = data.get("message")
                    if (
                        isinstance(message, str)
                        and "secondary rate limit" in message.lower()
                    ):
                        delay = _get_rate_limit_delay(exc.response, datetime.now(UTC))
                        raise GitHubRateLimitError(delay) from exc

            if exc.response.status_code == 404:
                raise RepositoryUnavailableError(
                    "Repository not found or inaccessible"
                ) from exc

            if exc.response.status_code == 429:
                delay = _get_rate_limit_delay(exc.response, datetime.now(UTC))
                raise GitHubRateLimitError(delay) from exc

            if exc.response.is_server_error:
                raise GitHubUnavailableError(
                    "GitHub is temporarily unavailable"
                ) from exc
            raise

        try:
            data = response.json()
            validated_data = GitHubRepositoryResponse.model_validate(data)
        except (json.JSONDecodeError, ValidationError) as exc:
            raise InvalidRepositoryResponseError(
                "Invalid GitHub repository response"
            ) from exc

        last_pushed_at = None

        if validated_data.pushed_at is not None:
            try:
                pushed_at = datetime.fromisoformat(validated_data.pushed_at)
            except ValueError as exc:
                raise InvalidRepositoryResponseError(
                    "Invalid GitHub repository timestamp"
                ) from exc
            if pushed_at.tzinfo is None or pushed_at.utcoffset() is None:
                raise InvalidRepositoryResponseError(
                    "GitHub repository timestamp must have a timezone"
                )

            last_pushed_at = pushed_at.astimezone(UTC)

        return RepositoryAnalysisResult(
            owner=validated_data.owner.login,
            repository=validated_data.name,
            stars=validated_data.stargazers_count,
            forks=validated_data.forks_count,
            open_issues=validated_data.open_issues_count,
            language=validated_data.language,
            archived=validated_data.archived,
            last_push_at=last_pushed_at,
        )


@asynccontextmanager
async def github_client_context(
    token: str | None = None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> AsyncIterator[GitHubClient]:

    async with httpx.AsyncClient(transport=transport) as client:
        yield GitHubClient(client, token)


def _parse_retry_after(value: str | None) -> float | None:
    if value is None:
        return None

    try:
        delay = float(value)
    except ValueError:
        return None

    if not math.isfinite(delay):
        return None
    if delay < 0:
        return None
    return delay


def _parse_rate_limit_reset(
    value: str | None, reference_time: datetime
) -> float | None:

    if reference_time.tzinfo is None or reference_time.utcoffset() is None:
        raise ValueError("reference_time must be timezone-aware")

    reset_timestamp = _parse_retry_after(value)

    if reset_timestamp is None:
        return None

    remaining_seconds = reset_timestamp - reference_time.timestamp()

    return max(0.0, remaining_seconds)


def _get_rate_limit_delay(
    response: httpx.Response,
    reference_time: datetime,
) -> float:
    retry_after_header = response.headers.get("Retry-After")
    retry_after_delay = _parse_retry_after(retry_after_header)

    if retry_after_delay is not None:
        return retry_after_delay

    remaining_header = response.headers.get("X-RateLimit-Remaining")
    if remaining_header == "0":
        reset_header = response.headers.get("X-RateLimit-Reset")
        reset_delay = _parse_rate_limit_reset(reset_header, reference_time)

        if reset_delay is not None:
            return reset_delay

    return 60.0
