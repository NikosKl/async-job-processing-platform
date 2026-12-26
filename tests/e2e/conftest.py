import os
from functools import partial
from pathlib import Path
from typing import Any, cast

import httpx
import pytest
from celery.contrib.testing.worker import start_worker
from dotenv import load_dotenv
from fastapi.testclient import TestClient
from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env.test")

import app.models  # noqa: E402, F401
from app.core.security import create_access_token, hash_password  # noqa: E402
from app.db.base import Base  # noqa: E402
from app.db.session import get_db  # noqa: E402
from app.main import app as fastapi_app  # noqa: E402
from app.providers.github import github_client_context  # noqa: E402
from app.repositories.user import create_user  # noqa: E402
from app.worker.celery_app import celery_app  # noqa: E402


@pytest.fixture()
def e2e_session_factory():
    database_url = os.getenv("E2E_DATABASE_URL")

    if not database_url:
        raise RuntimeError("E2E_DATABASE_URL is not set")

    engine = create_engine(database_url)

    try:
        Base.metadata.create_all(bind=engine)

        factory = sessionmaker(
            bind=engine,
            autoflush=False,
            expire_on_commit=False,
        )
        try:
            yield factory
        finally:
            with engine.begin() as connection:
                for table in reversed(Base.metadata.sorted_tables):
                    connection.execute(table.delete())
    finally:
        engine.dispose()


@pytest.fixture()
def e2e_client(e2e_session_factory):
    def override_get_db():
        with e2e_session_factory() as session:
            yield session

    fastapi_app.dependency_overrides[get_db] = override_get_db

    try:
        with TestClient(fastapi_app) as client:
            yield client
    finally:
        fastapi_app.dependency_overrides.pop(get_db, None)


@pytest.fixture()
def e2e_authenticated_headers(e2e_session_factory):
    with e2e_session_factory() as session:
        user = create_user(
            session,
            "e2e_user@example.com",
            hash_password("password123"),
        )

        session.commit()

        token = create_access_token(user.id)

        return {"Authorization": f"Bearer {token}"}


@pytest.fixture()
def e2e_github_transport():
    repositories = {
        "/repos/fastapi/fastapi": {
            "owner": {"login": "fastapi"},
            "name": "fastapi",
            "stargazers_count": 100,
            "forks_count": 20,
            "open_issues_count": 5,
            "language": "Python",
            "archived": False,
            "pushed_at": "2026-12-01T14:30:00Z",
        },
        "/repos/pallets/flask": {
            "owner": {"login": "pallets"},
            "name": "flask",
            "stargazers_count": 200,
            "forks_count": 30,
            "open_issues_count": 10,
            "language": "Python",
            "archived": False,
            "pushed_at": "2026-12-02T14:30:00Z",
        },
    }

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        assert request.url.scheme == "https"
        assert request.url.host == "api.github.com"

        if request.url.path not in repositories:
            raise AssertionError(f"Unexpected GitHub request: {request.url}")

        return httpx.Response(
            status_code=200,
            json=repositories[request.url.path],
        )

    return httpx.MockTransport(handler)


@pytest.fixture()
def e2e_worker(e2e_session_factory, e2e_github_transport, monkeypatch):
    broker_url = os.getenv("E2E_BROKER_URL")

    if not broker_url:
        raise RuntimeError("E2E_BROKER_URL is not set")

    if celery_app.conf.broker_url != broker_url:
        raise RuntimeError(
            "Set CELERY_BROKER_URL to E2E_BROKER_URL before running E2E tests"
        )

    if celery_app.conf.task_always_eager:
        raise RuntimeError("E2E tests require task_always_eager=False")

    with monkeypatch.context() as patches:
        patches.setattr(
            "app.worker.tasks.DBSession",
            e2e_session_factory,
        )
        patches.setattr(
            "app.worker.tasks.github_client_context",
            partial(
                github_client_context,
                transport=e2e_github_transport,
            ),
        )

        worker_context = cast(
            Any,
            start_worker(
                celery_app,
                pool="solo",
                concurrency=1,
                queues=["jobs"],
                perform_ping_check=False,
                shutdown_timeout=15,
            ),
        )

        with worker_context as worker:
            yield worker
