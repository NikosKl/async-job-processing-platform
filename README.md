# Async Job Processing Platform

A FastAPI backend that analyses batches of GitHub repositories with Celery. Submit up to 100 `owner/repository` identifiers, then read the job's progress, results, and execution history through the API. Results include stars, forks, open issues, language, archived status, and recent activity.

The focus is reliable background processing: accepting a job safely, retrying failures, recovering from worker crashes, and preventing old workers from overwriting newer results.

**Status:** The local platform and CI are implemented. It is not ready for public use; submission rate limiting and abuse controls are still missing. See [Known limitations](#known-limitations).

**Stack:** Python 3.13, FastAPI, PostgreSQL 17, SQLAlchemy, Alembic, Redis, Celery, HTTPX, Pytest, Docker Compose, and GitHub Actions.

## Architecture

```mermaid
flowchart LR
    Client -->|Authenticated submission| API[FastAPI]
    API -->|One transaction: job, items, outbox| DB[(PostgreSQL)]
    Beat[Celery Beat] -->|Schedules maintenance| Redis[(Redis broker)]
    Redis --> Worker[Celery worker]
    Worker --> Publisher[Outbox publisher]
    Publisher -->|Read pending messages| DB
    Publisher -->|Publish job IDs| Redis
    Worker --> Execution[Job execution]
    Execution --> GitHub[GitHub API]
    Execution -->|Claims, leases, results, attempts| DB
    Worker --> Recovery[Job recovery]
    Recovery --> DB
```

PostgreSQL is the source of truth. The API saves a job and its dispatch message together; the outbox publisher later sends the job ID to Redis. A worker claims the job, fetches repository data with bounded concurrency, and saves progress as items finish. Beat schedules publication and recovery tasks.

A job moves from `QUEUED` to `RUNNING`, then `COMPLETED`, `RETRYING`, or `FAILED`. `COMPLETED` means every repository has a result or an item error; a job can complete even when some repositories fail. Job retries preserve finished items.

## Docker quick start

Requires Docker with Compose v2.

```bash
cp .env.compose.example .env.compose
```

Edit `.env.compose`: set the PostgreSQL credentials and a long random `JWT_SECRET`. Keep `CELERY_BROKER_URL=redis://redis:6379/0`.

```bash
docker compose --env-file .env.compose up --build -d
```

Compose starts PostgreSQL, Redis, migrations, the API, a worker, and Beat. Application services wait for migrations to finish.

- **API docs:** [localhost:8000/docs](http://localhost:8000/docs)
- **Readiness:** [localhost:8000/health/ready](http://localhost:8000/health/ready)
- **Metrics:** [localhost:8000/metrics](http://localhost:8000/metrics)
- **Host datastore ports:** PostgreSQL `5433`, Redis `6379`, both bound to loopback.

```bash
docker compose --env-file .env.compose logs --tail 100 api worker beat
docker compose --env-file .env.compose down
```

Volumes retain data after `down`; **`down -v` deletes it**. PostgreSQL credentials initialize a new volume; changing the environment file does not update an existing database password.

## Submit a job

In the API docs, register through `POST /auth/register`, then log in through `POST /auth/login`. Login uses form data, with your email in the `username` field. Copy the returned access token:

```bash
TOKEN='paste-access-token-here'

curl -sS -X POST http://localhost:8000/jobs \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: repository-demo-001' \
  -d '{"type":"repository_batch_analysis","input":{"repositories":["fastapi/fastapi","pallets/flask"]}}'
```

The response is `201 Created` with a job ID and initial status `QUEUED`. Use the API docs to read `/jobs/{job_id}`, `/jobs/{job_id}/results`, and `/jobs/{job_id}/attempts`. Users can access only their own jobs.

Repeating a submission with the same user, key, and normalized payload returns the existing job. Reusing the key with a different payload returns `409 Conflict`.

## Reliability decisions

| Situation | How it is handled |
| --- | --- |
| A client repeats a submission | A user-scoped idempotency key and database uniqueness constraint prevent duplicate jobs. |
| Submission fails before commit | The job, repository items, and outbox message roll back together. |
| Redis is unavailable | The API can still accept jobs. Unpublished outbox messages wait for the broker and publisher to recover. |
| Publication succeeds but its database update fails | Publication may happen again; atomic job claims prevent concurrent ownership. |
| A known temporary GitHub error occurs | The item retries within a fixed attempt limit, respecting rate-limit delays. Permanent or exhausted errors become item results. |
| A retryable job-level error occurs | The failed attempt is recorded and a retry is scheduled through the outbox. Finished items are preserved. |
| A worker crashes | Its lease expires. Recovery records `WORKER_LOST` and retries the job or fails it when attempts are exhausted. |
| An old worker resumes | Execution-token checks reject writes from the old attempt after ownership changes. |
| A queued job's published message is lost | Recovery can create a new dispatch after the stale threshold, provided no unpublished dispatch exists. |

Delivery follows an **at-least-once** model. Execution tokens protect database writes; they cannot make external HTTP requests happen exactly once.

Defaults: two worker processes, ten concurrent repository requests per job, three job attempts, and three attempts per repository per execution. Leases last ten minutes and renew every minute. Beat schedules outbox publication every ten seconds and recovery every minute.

JSON logs include execution IDs and retry timing. Prometheus gauges track pending outbox messages, their oldest age, and expired running leases. Readiness checks PostgreSQL only.

## Testing

Use Python 3.13 with a virtual environment and install `requirements.txt`. Copy `.env.test.example` to `.env.test` and configure:

- `TEST_DATABASE_URL` and `E2E_DATABASE_URL`: separate, dedicated PostgreSQL test databases that you create first.
- `DATABASE_URL`: the same value as `TEST_DATABASE_URL`.
- `CELERY_BROKER_URL` and `E2E_BROKER_URL`: the same isolated Redis URL, for example `redis://localhost:6379/15`.
- `JWT_SECRET`: a test-only secret. Use host port `5433` if connecting to Compose's PostgreSQL.

**Fixtures delete test tables or rows. Use disposable databases and keep external workers off the test broker.** Load your trusted, shell-compatible environment file before running the suites separately:

```bash
set -a
. ./.env.test
set +a

pytest tests/unit
pytest tests/integration
pytest tests/e2e -v
```

Unit tests use mocks. Integration tests exercise real PostgreSQL transactions. E2E tests cover API submission, outbox publication, real Redis delivery, and saved results using an embedded Celery worker; GitHub responses are mocked.

[CI](.github/workflows/ci.yml) runs all three suites, Ruff checks, migrations and schema checks, and a Docker build.

## Known limitations

- Submission rate limiting and public-use abuse controls are not implemented. Health and metrics endpoints are unauthenticated.
- Long GitHub rate-limit waits occupy a worker slot and do not wake early when quota returns. Maintenance also needs available worker capacity, Beat, and Redis.
- Lost-message recovery targets `QUEUED` jobs. It does not redispatch a `RETRYING` job whose message was marked published and then lost.
- Unclassified provider exceptions can fail the whole job; known repository errors are isolated to items.
- The E2E worker runs in a thread with the `solo` pool. Abrupt process death and prefork behavior need separate process-level checks.
- The platform supports repository batch analysis only. Job cancellation and refresh tokens are not implemented.
