import asyncio
from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import patch

import httpx
import pytest

from app.domain.exceptions import (
    GitHubRateLimitError,
    GitHubUnavailableError,
    InvalidRepositoryResponseError,
    RepositoryUnavailableError,
)
from app.domain.repository_analysis import RepositoryAnalysisResult
from app.providers.github import (
    GitHubClient,
    _parse_rate_limit_reset,
    _parse_retry_after,
    github_client_context,
)

# HANDLERS


def successful_repo_handler(
    request: httpx.Request, archived: bool = False
) -> httpx.Response:
    assert request.method == "GET"
    assert request.url.scheme == "https"
    assert request.url.host == "api.github.com"
    assert request.url.path == "/repos/fastapi/fastapi"

    json = {
        "owner": {"login": "fastapi"},
        "name": "fastapi",
        "stargazers_count": 100,
        "forks_count": 20,
        "open_issues_count": 5,
        "language": "Python",
        "archived": archived,
        "pushed_at": "2026-11-05T14:30:00Z",
    }

    return httpx.Response(status_code=200, json=json)


def zero_metrics_handler(request: httpx.Request) -> httpx.Response:
    assert request.method == "GET"
    assert request.url.scheme == "https"
    assert request.url.host == "api.github.com"
    assert request.url.path == "/repos/fastapi/fastapi"

    return httpx.Response(
        status_code=200,
        json={
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 0,
            "forks_count": 0,
            "open_issues_count": 0,
            "language": "Python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        },
    )


def not_found_handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        status_code=404,
        json={
            "message": "Not Found",
        },
    )


def missing_field_handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        status_code=200,
        json={
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "Python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        },
    )


def invalid_json_handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        status_code=200,
        content="{invalid json}",
    )


def non_object_json_handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(status_code=200, json=["fastapi", "sqlalchemy"])


def extra_fields_handler(request: httpx.Request) -> httpx.Response:
    return httpx.Response(
        status_code=200,
        json={
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "description": "A Python web framework",
            "language": "Python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
            "html_url": "https://github.com/fastapi/fastapi",
        },
    )


# TESTS


def test_github_client_sends_correct_request():
    transport = httpx.MockTransport(successful_repo_handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "archived",
    [
        pytest.param(True, id="archived"),
        pytest.param(False, id="not-archived"),
    ],
)
def test_github_client_maps_repository_response(archived):
    transport = httpx.MockTransport(
        lambda request: successful_repo_handler(request, archived=archived)
    )

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            result = await github_client.get_repository("fastapi", "fastapi")

        assert isinstance(result, RepositoryAnalysisResult)
        assert result.owner == "fastapi"
        assert result.repository == "fastapi"
        assert result.stars == 100
        assert result.forks == 20
        assert result.open_issues == 5
        assert result.language == "Python"
        assert result.archived is archived
        assert result.last_push_at == datetime(2026, 11, 5, 14, 30, tzinfo=UTC)

    asyncio.run(run_test())


def test_github_client_preserves_zero_metrics():
    transport = httpx.MockTransport(zero_metrics_handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            result = await github_client.get_repository("fastapi", "fastapi")

        assert isinstance(result, RepositoryAnalysisResult)
        assert result.owner == "fastapi"
        assert result.repository == "fastapi"
        assert result.stars == 0
        assert result.forks == 0
        assert result.open_issues == 0
        assert result.language == "Python"

    asyncio.run(run_test())


def test_github_client_raises_on_404_response():
    transport = httpx.MockTransport(not_found_handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(RepositoryUnavailableError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)
            assert exc_info.value.__cause__.response.status_code == 404

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "error_type",
    [
        pytest.param(httpx.ReadTimeout, id="read-timeout"),
        pytest.param(httpx.ConnectTimeout, id="connect-timeout"),
        pytest.param(httpx.ConnectError, id="connect-error"),
    ],
)
def test_github_client_translates_transport_errors(error_type):

    def timeout_handler(request: httpx.Request) -> httpx.Response:
        raise error_type("Connection failed", request=request)

    transport = httpx.MockTransport(timeout_handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(GitHubUnavailableError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert isinstance(exc_info.value.__cause__, error_type)

    asyncio.run(run_test())


def test_github_client_raises_on_missing_required_field():
    transport = httpx.MockTransport(missing_field_handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "metric",
    [
        pytest.param("stargazers_count", id="stargazers_count"),
        pytest.param("forks_count", id="forks_count"),
        pytest.param("open_issues_count", id="open_issues_count"),
    ],
)
@pytest.mark.parametrize(
    "invalid_value",
    [
        pytest.param(None, id="none"),
        pytest.param("100", id="100"),
        pytest.param(True, id="true"),
        pytest.param(1.5, id="1.5"),
        pytest.param(-1, id="-1"),
    ],
)
def test_github_client_rejects_invalid_metrics(metric, invalid_value):

    def handler(request: httpx.Request) -> httpx.Response:
        data = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "Python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
            metric: invalid_value,
        }

        return httpx.Response(status_code=200, json=data)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "field",
    [
        pytest.param("login", id="login"),
        pytest.param("name", id="name"),
    ],
)
@pytest.mark.parametrize(
    "invalid_value",
    [
        pytest.param(None, id="none"),
        pytest.param("", id="empty"),
        pytest.param("   ", id="gap"),
        pytest.param(123, id="123"),
        pytest.param(True, id="true"),
    ],
)
def test_github_client_rejects_invalid_identifiers(field, invalid_value):
    def handler(request: httpx.Request) -> httpx.Response:
        data = {
            "owner": {"login": invalid_value if field == "login" else "fastapi"},
            "name": invalid_value if field == "name" else "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "Python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=data)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "missing_field",
    [
        pytest.param("owner", id="owner"),
        pytest.param("login", id="login"),
        pytest.param("name", id="name"),
    ],
)
def test_github_client_rejects_missing_identifiers(missing_field):
    def handler(request: httpx.Request) -> httpx.Response:
        data = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "Python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        if missing_field == "owner":
            del data["owner"]
        elif missing_field == "login":
            del data["owner"]["login"]
        else:
            del data["name"]

        return httpx.Response(status_code=200, json=data)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_rejects_invalid_json():
    transport = httpx.MockTransport(invalid_json_handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_rejects_non_object_json():
    transport = httpx.MockTransport(non_object_json_handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_ignores_extra_fields():
    transport = httpx.MockTransport(extra_fields_handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            result = await github_client.get_repository("fastapi", "fastapi")

        assert isinstance(result, RepositoryAnalysisResult)
        assert result.owner == "fastapi"
        assert result.repository == "fastapi"
        assert result.stars == 100
        assert result.forks == 20
        assert result.open_issues == 5

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "status_code",
    [
        pytest.param(500, id="500"),
        pytest.param(502, id="502"),
        pytest.param(503, id="503"),
    ],
)
def test_github_client_raises_on_server_error(status_code):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=status_code, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(GitHubUnavailableError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)
            assert exc_info.value.__cause__.response.status_code == status_code

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "status_code",
    [
        pytest.param(401, id="403"),
        pytest.param(403, id="403"),
    ],
)
def test_github_client_preserves_other_http_errors(status_code):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=status_code, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(httpx.HTTPStatusError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.response.status_code == status_code

    asyncio.run(run_test())


def test_github_client_sends_required_headers():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Accept"] == "application/vnd.github+json"
        assert request.headers["User-Agent"] == "async-job-processing-platform"
        assert request.headers["X-GitHub-Api-Version"] == "2026-03-10"

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_sends_bearer_token():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer fake-token-123"

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client, token="fake-token-123")

            await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_does_not_send_authorization_without_token():
    def handler(request: httpx.Request) -> httpx.Response:
        assert "Authorization" not in request.headers

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_does_not_send_authorization_with_empty_token():
    def handler(request: httpx.Request) -> httpx.Response:
        assert "Authorization" not in request.headers

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client, token="")

            await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_does_not_modify_client_headers():
    def handler(request: httpx.Request) -> httpx.Response:

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            original_headers = client.headers.copy()

            github_client = GitHubClient(client, token="fake-token-123")

            await github_client.get_repository("fastapi", "fastapi")

            assert client.headers == original_headers

    asyncio.run(run_test())


def test_github_client_context_uses_supplied_token():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer fake-token-123"

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with github_client_context(
            token="fake-token-123",
            transport=transport,
        ) as github:
            await github.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_context_reuses_http_client():

    requests = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)

        assert request.headers["Authorization"] == "Bearer fake-token-123"

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with github_client_context(
            token="fake-token-123",
            transport=transport,
        ) as github:
            original_client = github._client

            await github.get_repository("fastapi", "fastapi")
            await github.get_repository("sqlalchemy", "sqlalchemy")

        assert github._client is original_client
        assert len(requests) == 2

    asyncio.run(run_test())


def test_github_client_context_closes_http_client_on_exit():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer fake-token-123"

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with github_client_context(
            token="fake-token-123",
            transport=transport,
        ) as github:
            client = github._client
            assert not client.is_closed

            await github.get_repository("fastapi", "fastapi")

        assert client.is_closed

    asyncio.run(run_test())


def test_github_client_context_closes_http_client_on_exception():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer fake-token-123"

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        with pytest.raises(RuntimeError):
            async with github_client_context(
                token="fake-token-123",
                transport=transport,
            ) as github:
                client = github._client
                assert not client.is_closed

                raise RuntimeError("test failure")

        assert client.is_closed

    asyncio.run(run_test())


def test_github_client_context_creates_separate_http_clients():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer fake-token-123"

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with github_client_context(
            token="fake-token-123",
            transport=transport,
        ) as github:
            client_a = github._client

        async with github_client_context(
            token="fake-token-123",
            transport=transport,
        ) as github:
            client_b = github._client

        assert client_a is not client_b

    asyncio.run(run_test())


def test_github_client_accepts_null_language():
    def handler(request: httpx.Request) -> httpx.Response:

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": None,
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client, token="fake-token-123")

            result = await github_client.get_repository("fastapi", "fastapi")

            assert result.language is None

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "language",
    [
        pytest.param({}, id="missing"),
        pytest.param({"language": ""}, id="empty-string"),
        pytest.param({"language": 123}, id="invalid-type"),
    ],
)
def test_github_client_rejects_invalid_language(language):
    def handler(request: httpx.Request) -> httpx.Response:

        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "archived": True,
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        json.update(language)

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client, token="fake-token-123")

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "archived_fields",
    [
        pytest.param({}, id="missing"),
        pytest.param({"archived": None}, id="null"),
        pytest.param({"archived": 0}, id="zero"),
        pytest.param({"archived": 1}, id="one"),
        pytest.param({"archived": "false"}, id="string"),
    ],
)
def test_github_client_rejects_invalid_archived(archived_fields):
    def handler(request: httpx.Request) -> httpx.Response:
        json: dict[str, object] = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "python",
            "pushed_at": "2026-11-05T14:30:00Z",
        }

        json.update(archived_fields)

        return httpx.Response(status_code=200, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client, token="fake-token-123")

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


def test_github_client_normalizes_push_timestamp_to_utc():
    def handler(request: httpx.Request) -> httpx.Response:
        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "Python",
            "archived": True,
            "pushed_at": "2026-11-05T16:30:00+02:00",
        }

        return httpx.Response(status_code=200, json=json)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            result = await github_client.get_repository("fastapi", "fastapi")

            assert result.last_push_at is not None
            assert result.last_push_at.tzinfo is UTC
            assert result.last_push_at == datetime(2026, 11, 5, 14, 30, tzinfo=UTC)

    asyncio.run(run_test())


def test_github_client_accepts_null_pushed_at():
    def handler(request: httpx.Request) -> httpx.Response:
        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "Python",
            "archived": True,
            "pushed_at": None,
        }

        return httpx.Response(status_code=200, json=json)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            result = await github_client.get_repository("fastapi", "fastapi")

            assert result.last_push_at is None

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "pushed_at",
    [
        pytest.param({}, id="missing"),
        pytest.param({"pushed_at": "invalid date"}, id="malformed"),
        pytest.param({"pushed_at": "2026-11-05T14:30:00"}, id="naive"),
        pytest.param({"pushed_at": 123}, id="numeric"),
        pytest.param({"pushed_at": True}, id="true"),
        pytest.param({"pushed_at": False}, id="false"),
    ],
)
def test_github_client_rejects_invalid_pushed_at(pushed_at):
    def handler(request: httpx.Request) -> httpx.Response:
        json = {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "Python",
            "archived": True,
        }

        json.update(pushed_at)

        return httpx.Response(status_code=200, json=json)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(InvalidRepositoryResponseError):
                await github_client.get_repository("fastapi", "fastapi")

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "header_value, expected",
    [
        pytest.param("60", 60.0, id="positive"),
        pytest.param("0", 0.0, id="zero"),
        pytest.param(" 30 ", 30.0, id="whitespace"),
        pytest.param(None, None, id="missing"),
        pytest.param("", None, id="empty"),
        pytest.param("invalid", None, id="nonnumeric"),
        pytest.param("-5", None, id="negative"),
        pytest.param("nan", None, id="nan"),
        pytest.param("inf", None, id="positive-infinity"),
        pytest.param("-inf", None, id="negative-infinity"),
    ],
)
def test_parse_retry_after(
    header_value: str | None,
    expected: float | None,
):
    result = _parse_retry_after(header_value)

    assert result == expected


def test_parse_rate_limit_reset_returns_remaining_seconds():
    reference_time = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)

    reset_timestamp = reference_time.timestamp() + 60
    header_value = str(reset_timestamp)

    result = _parse_rate_limit_reset(header_value, reference_time)

    assert result == 60.0


@pytest.mark.parametrize(
    "offset_seconds",
    [
        pytest.param(0, id="equal"),
        pytest.param(-60, id="past"),
    ],
)
def test_parse_rate_limit_reset_returns_zero_for_expired_timestamp(
    offset_seconds: int,
):
    reference_time = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)

    header_value = str(reference_time.timestamp() + offset_seconds)

    result = _parse_rate_limit_reset(header_value, reference_time)

    assert result == 0.0


def test_parse_rate_limit_reset_accepts_whitespace():
    reference_time = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)

    reset_timestamp = reference_time.timestamp() + 60

    header_value = f"   {reset_timestamp}   "

    result = _parse_rate_limit_reset(header_value, reference_time)

    assert result == 60.0


def test_parse_rate_limit_reset_rejects_naive_reference_time():
    reference_time = datetime(2026, 11, 24, 12, 0)

    header_value = str(reference_time.timestamp())
    with pytest.raises(ValueError, match="reference_time must be timezone-aware"):
        _parse_rate_limit_reset(header_value, reference_time)


def test_parse_rate_limit_reset_handles_different_utc_offsets():
    reference_time_utc = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)

    reference_time_offset = datetime(
        2026, 11, 24, 14, 0, tzinfo=timezone(timedelta(hours=2))
    )

    header_value = str(reference_time_utc.timestamp() + 60)

    result = _parse_rate_limit_reset(header_value, reference_time_utc)
    result_offset = _parse_rate_limit_reset(header_value, reference_time_offset)

    assert result == 60.0
    assert result_offset == 60.0


@pytest.mark.parametrize(
    "header_value",
    [
        pytest.param("-1", id="negative"),
        pytest.param("inf", id="positive-infinity"),
        pytest.param("-inf", id="negative-infinity"),
        pytest.param("nan", id="nan"),
        pytest.param("", id="empty"),
        pytest.param("invalid", id="nonnumeric"),
        pytest.param(None, id="missing"),
    ],
)
def test_parse_rate_limit_rejects_invalid_header(header_value: str | None):
    reference_time_utc = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)

    result = _parse_rate_limit_reset(header_value, reference_time_utc)

    assert result is None


def test_github_client_raises_rate_limit_error_on_429():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status_code=429, headers={"Retry-After": "30"}, request=request
        )

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(GitHubRateLimitError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.retry_after_seconds == 30.0
            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(run_test())


def test_github_client_raises_rate_limit_error_on_403_with_retry_after():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status_code=403, headers={"Retry-After": "30"}, request=request
        )

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(GitHubRateLimitError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.retry_after_seconds == 30.0
            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "status_code",
    [
        pytest.param(403, id="403"),
        pytest.param(429, id="429"),
    ],
)
def test_github_client_raises_rate_limit_error_with_reset(status_code):
    reference_time = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)
    reset_timestamp = str(reference_time.timestamp() + 120)

    def handler(request: httpx.Request) -> httpx.Response:

        return httpx.Response(
            status_code=status_code,
            headers={
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset": reset_timestamp,
            },
            request=request,
        )

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with patch("app.providers.github.datetime") as clock_mock:
                clock_mock.now.return_value = reference_time

                with pytest.raises(GitHubRateLimitError) as exc_info:
                    await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.retry_after_seconds == 120.0

            original_error = exc_info.value.__cause__
            assert isinstance(original_error, httpx.HTTPStatusError)
            assert original_error.response.status_code == status_code

    asyncio.run(run_test())


def test_github_client_rate_limit_prefers_retry_after():
    reference_time = datetime(2026, 11, 24, 12, 0, tzinfo=UTC)
    reset_timestamp = str(reference_time.timestamp() + 60)

    def handler(request: httpx.Request) -> httpx.Response:

        return httpx.Response(
            status_code=403,
            headers={
                "retry-after": "30",
                "X-RateLimit-Remaining": "0",
                "X-RateLimit-Reset": reset_timestamp,
            },
            request=request,
        )

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with patch("app.providers.github.datetime") as clock_mock:
                clock_mock.now.return_value = reference_time

                with pytest.raises(GitHubRateLimitError) as exc_info:
                    await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.retry_after_seconds == 30.0
            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(run_test())


def test_github_client_rate_limit_accepts_zero_retry_after():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            status_code=429, headers={"Retry-After": "0"}, request=request
        )

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(GitHubRateLimitError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.retry_after_seconds == 0.0
            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "headers",
    [
        pytest.param({}, id="missing"),
        pytest.param({"Retry-After": "invalid"}, id="invalid"),
    ],
)
def test_github_client_rate_limit_uses_fallback_delay(headers):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=429, headers=headers, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(GitHubRateLimitError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.retry_after_seconds == 60.0
            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(run_test())


def test_github_client_recognizes_secondary_rate_limit():
    def handler(request: httpx.Request) -> httpx.Response:
        json = {"message": "You have exceeded a secondary rate limit"}

        return httpx.Response(status_code=403, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(GitHubRateLimitError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.retry_after_seconds == 60.0
            assert isinstance(exc_info.value.__cause__, httpx.HTTPStatusError)

    asyncio.run(run_test())


def test_github_client_preserves_ordinary_403_error():
    def handler(request: httpx.Request) -> httpx.Response:
        json = {"message": "Resource not accessible by integration"}

        return httpx.Response(status_code=403, json=json, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(httpx.HTTPStatusError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.response.status_code == 403

    asyncio.run(run_test())


@pytest.mark.parametrize(
    "body",
    [
        pytest.param("not valid json", id="malformed"),
        pytest.param('["forbidden"]', id="json-list"),
        pytest.param('{"message": 123}', id="invalid-message"),
    ],
)
def test_github_client_preserves_403_with_unexpected_json(body):
    def handler(request: httpx.Request) -> httpx.Response:

        return httpx.Response(status_code=403, content=body, request=request)

    transport = httpx.MockTransport(handler)

    async def run_test():
        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            with pytest.raises(httpx.HTTPStatusError) as exc_info:
                await github_client.get_repository("fastapi", "fastapi")

            assert exc_info.value.response.status_code == 403

    asyncio.run(run_test())


def test_github_client_follows_repository_redirect():
    requested_urls = []

    original_url = "https://api.github.com/repos/old-owner/old-repo"
    canonical_url = "https://api.github.com/repos/new-owner/new-repo"

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        assert request.method == "GET"
        assert request.headers["Authorization"] == "Bearer test-token"

        if str(request.url) == original_url:
            return httpx.Response(
                status_code=301,
                headers={"Location": canonical_url},
            )

        if str(request.url) == canonical_url:
            return httpx.Response(
                status_code=200,
                json={
                    "owner": {"login": "new-owner"},
                    "name": "new-repo",
                    "stargazers_count": 100,
                    "forks_count": 20,
                    "open_issues_count": 5,
                    "language": "Python",
                    "archived": False,
                    "pushed_at": "2026-11-05T14:30:00Z",
                },
            )

        raise AssertionError(f"Unexpected request: {request.url}")

    async def run_test():
        transport = httpx.MockTransport(handler)

        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client, token="test-token")

            return await github_client.get_repository("old-owner", "old-repo")

    result = asyncio.run(run_test())

    assert requested_urls == [original_url, canonical_url]
    assert result.owner == "new-owner"
    assert result.repository == "new-repo"
    assert result.stars == 100
    assert result.forks == 20
    assert result.open_issues == 5
    assert result.language == "Python"
    assert result.archived is False
    assert result.last_push_at == datetime(2026, 11, 5, 14, 30, tzinfo=UTC)


def test_github_client_resolves_relative_redirect():
    requested_urls = []

    original_url = "https://api.github.com/repos/old-owner/old-repo"
    canonical_url = "https://api.github.com/repos/fastapi/fastapi"

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if str(request.url) == original_url:
            return httpx.Response(
                status_code=301,
                headers={"Location": "/repos/fastapi/fastapi"},
            )

        if str(request.url) == canonical_url:
            return successful_repo_handler(request)

        raise AssertionError(f"Unexpected request: {request.url}")

    async def run_test():
        transport = httpx.MockTransport(handler)

        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            return await github_client.get_repository("old-owner", "old-repo")

    result = asyncio.run(run_test())

    assert requested_urls == [original_url, canonical_url]
    assert result.owner == "fastapi"
    assert result.repository == "fastapi"
    assert result.stars == 100


def test_github_client_allows_three_redirects():
    requested_urls = []

    urls = [
        "https://api.github.com/repos/old-owner/old-repo",
        "https://api.github.com/repos/intermediate/first",
        "https://api.github.com/repos/intermediate/second",
        "https://api.github.com/repos/fastapi/fastapi",
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        index = len(requested_urls) - 1

        assert index < len(urls), "Unexpected extra request"
        assert str(request.url) == urls[index]

        if index < 3:
            return httpx.Response(
                status_code=301,
                headers={"Location": urls[index + 1]},
            )

        return successful_repo_handler(request)

    async def run_test():
        transport = httpx.MockTransport(handler)

        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            return await github_client.get_repository("old-owner", "old-repo")

    result = asyncio.run(run_test())

    assert requested_urls == urls
    assert result.owner == "fastapi"
    assert result.repository == "fastapi"
    assert result.stars == 100


def test_github_client_rejects_fourth_redirect():
    requested_urls = []

    urls = [
        "https://api.github.com/repos/old-owner/old-repo",
        "https://api.github.com/repos/intermediate/first",
        "https://api.github.com/repos/intermediate/second",
        "https://api.github.com/repos/intermediate/third",
        "https://api.github.com/repos/fastapi/fastapi",
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))
        index = len(requested_urls) - 1

        assert index < 4, "Client followed a fourth redirect"
        assert str(request.url) == urls[index]

        return httpx.Response(
            status_code=301,
            headers={"Location": urls[index + 1]},
        )

    async def run_test():
        transport = httpx.MockTransport(handler)

        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            await github_client.get_repository("old-owner", "old-repo")

    with pytest.raises(
        RepositoryUnavailableError,
        match="GitHub redirect limit exceeded",
    ):
        asyncio.run(run_test())

    assert requested_urls == urls[:4]


@pytest.mark.parametrize(
    "location",
    [
        pytest.param(None, id="missing-location"),
        pytest.param("", id="empty-location"),
        pytest.param("   ", id="whitespace-location"),
        pytest.param("https://", id="missing-host"),
        pytest.param(
            "https://api.github.com:invalid/repos/fastapi/fastapi",
            id="invalid-port",
        ),
    ],
)
def test_github_client_rejects_missing_or_invalid_redirect_location(location):
    requested_urls = []
    original_url = "https://api.github.com/repos/old-owner/old-repo"

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        assert len(requested_urls) == 1, "Invalid redirect was followed"
        assert str(request.url) == original_url

        headers = {} if location is None else {"Location": location}

        return httpx.Response(
            status_code=301,
            headers=headers,
        )

    async def run_test():
        transport = httpx.MockTransport(handler)

        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            await github_client.get_repository("old-owner", "old-repo")

    with pytest.raises(RepositoryUnavailableError):
        asyncio.run(run_test())

    assert requested_urls == [original_url]


@pytest.mark.parametrize(
    "location",
    [
        pytest.param(
            "http://api.github.com/repos/fastapi/fastapi",
            id="http-scheme",
        ),
        pytest.param(
            "https://example.com/repos/fastapi/fastapi",
            id="different-host",
        ),
        pytest.param(
            "https://api.github.com.example.com/repos/fastapi/fastapi",
            id="lookalike-host",
        ),
        pytest.param(
            "//example.com/repos/fastapi/fastapi",
            id="relative-scheme-different-host",
        ),
        pytest.param(
            "https://user:password@api.github.com/repos/fastapi/fastapi",
            id="embedded-credentials",
        ),
        pytest.param(
            "https://api.github.com:8443/repos/fastapi/fastapi",
            id="alternate-port",
        ),
    ],
)
def test_github_client_rejects_disallowed_redirect_destination(location):
    requested_urls = []
    original_url = "https://api.github.com/repos/old-owner/old-repo"

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        assert len(requested_urls) == 1, "Disallowed destination was requested"
        assert str(request.url) == original_url
        assert request.headers["Authorization"] == "Bearer test-token"

        return httpx.Response(
            status_code=301,
            headers={"Location": location},
        )

    async def run_test():
        transport = httpx.MockTransport(handler)

        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client, token="test-token")

            await github_client.get_repository("old-owner", "old-repo")

    with pytest.raises(RepositoryUnavailableError):
        asyncio.run(run_test())

    assert requested_urls == [original_url]


@pytest.mark.parametrize(
    ("status_code", "headers", "expected_error"),
    [
        pytest.param(
            404,
            {},
            RepositoryUnavailableError,
            id="not-found",
        ),
        pytest.param(
            429,
            {"Retry-After": "30"},
            GitHubRateLimitError,
            id="rate-limited-429",
        ),
        pytest.param(
            403,
            {"Retry-After": "30"},
            GitHubRateLimitError,
            id="rate-limited-403",
        ),
        pytest.param(
            503,
            {},
            GitHubUnavailableError,
            id="server-error",
        ),
    ],
)
def test_github_client_preserves_error_classification_after_redirect(
    status_code, headers, expected_error
):
    requested_urls = []

    original_url = "https://api.github.com/repos/old-owner/old-repo"
    canonical_url = "https://api.github.com/repos/fastapi/fastapi"

    def handler(request: httpx.Request) -> httpx.Response:
        requested_urls.append(str(request.url))

        if str(request.url) == original_url:
            return httpx.Response(
                status_code=301,
                headers={"Location": canonical_url},
            )

        if str(request.url) == canonical_url:
            return httpx.Response(
                status_code=status_code,
                headers=headers,
                json={"message": "Provider error"},
            )

        raise AssertionError(f"Unexpected request: {request.url}")

    async def run_test():
        transport = httpx.MockTransport(handler)

        async with httpx.AsyncClient(transport=transport) as client:
            github_client = GitHubClient(client)

            await github_client.get_repository("old-owner", "old-repo")

    with pytest.raises(expected_error) as exc_info:
        asyncio.run(run_test())

    assert requested_urls == [original_url, canonical_url]

    if isinstance(exc_info.value, GitHubRateLimitError):
        assert exc_info.value.retry_after_seconds == 30.0
