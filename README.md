# Async Job Processing Platform

A FastAPI backend that accepts batches of GitHub repository identifiers and analyses them asynchronously with Celery. PostgreSQL stores job state, results, execution history, and dispatch intent. Redis transports work between processes.

The project focuses on reliable background execution: idempotent submissions, transactional outbox publication, bounded concurrency, retries, renewable worker leases, and rejection of stale-worker writes.

**Status:** the local platform and CI are implemented. Public-use controls, including submission rate limiting, remain unfinished. See [Known limitations](#known-limitations).

## Features

- Register and authenticate users with password hashing and JWT bearer tokens.
- Submit 1–100 repositories per job using `owner/repository` identifiers.
- Replay submissions safely with a required, user-scoped `Idempotency-Key`.
- Persist each job, its repository items, and an outbox message in one transaction.
- Analyse repositories concurrently and save results and progress incrementally.
- Retry classified transient failures and respect GitHub rate-limit delays.
- Claim jobs atomically and retain a separate execution attempt history.
- Recover expired worker leases and fence writes from obsolete executions.
- Redispatch stale queued jobs without creating another pending dispatch.
- Expose JSON logs, health checks, and Prometheus metrics.

## Stack

Python 3.13 · FastAPI · PostgreSQL 17 · SQLAlchemy · Alembic · Redis · Celery · HTTPX · Prometheus Python client · Pytest · Ruff · Docker Compose · GitHub Actions

This is one codebase running as multiple processes, rather than a collection of microservices.

## Architecture

```mermaid
flowchart LR
    Client -->|Authenticated submission| API[FastAPI]
    API -->|One transaction: job, items, outbox| DB[(PostgreSQL)]
    Beat[Celery Beat] -->|Schedules maintenance tasks| Redis[(Redis broker)]
    Redis --> Worker[Celery worker]
    Worker --> Publisher[Outbox publisher]
    Publisher -->|Read pending dispatches| DB
    Publisher -->|Publish job ID| Redis
    Worker --> Execution[Job execution service]
    Execution --> Handler[Repository analysis handler]
    Handler --> GitHub[GitHub API]
    Execution -->|Claims, leases, results, attempts| DB
    Worker --> Recovery[Lease and queued-job reconciliation]
    Recovery --> DB
```

1. The API commits a queued job, repository items, and a `PROCESS_JOB` outbox message, then returns the job ID.
2. Beat schedules the outbox publisher, which sends due job IDs through Redis.
3. A worker atomically claims an eligible job, generates an execution token, and creates a `JobAttempt`.
4. The handler fetches GitHub data using a shared async client and bounded per-job concurrency.
5. Results and progress are committed incrementally. Completion updates the job and its attempt together.
6. Maintenance recovers expired running jobs and redispatches eligible stale queued jobs.

The API can durably accept a job while Redis is unavailable. Execution waits until the broker and background processes are available again. Redis does not own job state.

## Run locally with Docker Compose

Prerequisites: Docker Engine or Docker Desktop with Docker Compose v2, plus Git. Host Python is needed only for development commands and tests outside containers.

From the repository root:

```bash
cp .env.compose.example .env.compose
```

Edit `.env.compose`:

| Variable | Purpose |
| --- | --- |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Local PostgreSQL credentials and database. URL-encode special characters where used in a connection URL. |
| `JWT_SECRET` | A long random secret shared by application processes. Replace the example value. |
| `CELERY_BROKER_URL` | Use `redis://redis:6379/0` inside Compose. |
| `GITHUB_TOKEN` | Optional GitHub token. The provider sends it when configured. |
| `ENVIRONMENT` | Environment label; defaults to `development` in the Compose API service. |

Start the platform:

```bash
docker compose --env-file .env.compose up --build -d
docker compose --env-file .env.compose ps -a
```

Compose runs `postgres`, `redis`, `migrate`, `api`, `worker`, and `beat`. PostgreSQL must become healthy before migrations run; application services wait for successful migrations. Worker and Beat also wait for Redis readiness. The API health check calls `/health/ready`.

| Resource | Host address |
| --- | --- |
| API | `http://localhost:8000` |
| Interactive API docs | `http://localhost:8000/docs` |
| OpenAPI schema | `http://localhost:8000/openapi.json` |
| PostgreSQL | `127.0.0.1:5433` |
| Redis | `127.0.0.1:6379` |

Containers use `postgres:5432` and `redis:6379` internally. PostgreSQL's host port is **5433** so it can coexist with a local PostgreSQL instance on 5432. Both datastore ports bind to loopback.

Inspect logs or stop the platform:

```bash
docker compose --env-file .env.compose logs --tail 100 api worker beat
docker compose --env-file .env.compose down
```

Named volumes retain PostgreSQL and Redis data across ordinary container replacement and `down`. **`down -v` deletes these volumes and their data.** PostgreSQL initialization credentials apply when its data volume is first created; editing the environment file does not change an existing database role's password.

The application image runs as the non-root `app` user. Beat writes its schedule file under `/var/lib/job-platform`; that file is not stored in a named volume.

## API walkthrough

These examples use a POSIX-compatible shell and `curl`. Start the full Compose platform first.

### Register and log in

```bash
curl -sS -X POST http://localhost:8000/auth/register \
  -H 'Content-Type: application/json' \
  -d '{"email":"demo@example.com","password":"local-demo-password"}'

curl -sS -X POST http://localhost:8000/auth/login \
  --data-urlencode 'username=demo@example.com' \
  --data-urlencode 'password=local-demo-password'
```

Registration returns `201 Created`. Login accepts form data: put the email address in the `username` field. Copy the returned `access_token` into your shell:

```bash
TOKEN='paste-access-token-here'
```

Tokens expire after 30 minutes by default. Passwords must contain 8–128 characters.

### Submit a repository batch

```bash
curl -sS -X POST http://localhost:8000/jobs \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: repository-demo-001' \
  -d '{"type":"repository_batch_analysis","input":{"repositories":["fastapi/fastapi","pallets/flask"]}}'
```

The current endpoint returns **`201 Created`** with a job detail object, initially `QUEUED`. This acknowledges durable creation; processing happens asynchronously. Copy its `id`:

```bash
JOB_ID='paste-job-uuid-here'

curl -sS "http://localhost:8000/jobs/$JOB_ID" \
  -H "Authorization: Bearer $TOKEN"

curl -sS "http://localhost:8000/jobs/$JOB_ID/results" \
  -H "Authorization: Bearer $TOKEN"

curl -sS "http://localhost:8000/jobs/$JOB_ID/attempts" \
  -H "Authorization: Bearer $TOKEN"
```

Repeat the POST with the same user, key, and normalized payload to retrieve the existing job. Reusing the key with a different payload returns `409 Conflict`. Database uniqueness protects concurrent submissions. Repository casing is normalized for the request fingerprint; repository order remains significant. Duplicate identifiers within a batch, including case-only duplicates, are rejected.

### Endpoints

| Method | Path | Purpose |
| --- | --- | --- |
| POST | `/auth/register` | Register a user. |
| POST | `/auth/login` | Obtain a bearer token using form data. |
| POST | `/jobs` | Create or replay a job; requires authentication and `Idempotency-Key`. |
| GET | `/jobs` | List owned jobs with pagination and optional filters. |
| GET | `/jobs/{job_id}` | Read owned job state and progress. |
| GET | `/jobs/{job_id}/results` | Read repository results, including item errors. |
| GET | `/jobs/{job_id}/attempts` | Read execution history. |
| GET | `/health/live` | Check API process liveness. |
| GET | `/health/ready` | Check API database connectivity. |
| GET | `/metrics` | Read operational gauges in Prometheus text format. |

Job endpoints require a bearer token. Requests for another user's job return `404`. The health and metrics endpoints do not require authentication.

List query parameters are `limit` (1–100, default 20), `offset` (default 0), `status`, and `type`. Enum values use the uppercase response representation, for example:

```bash
curl -sS 'http://localhost:8000/jobs?limit=10&offset=0&status=COMPLETED&type=REPOSITORY_BATCH_ANALYSIS' \
  -H "Authorization: Bearer $TOKEN"
```

## Results and job lifecycle

Persisted repository results include stars, forks, open issues, primary language, archived status, last-push time, and activity classification. Item failures include an error type, message, and attempt count.

Activity classification is based on the time since the last push at analysis time:

| Classification | Last push |
| --- | --- |
| `HIGH` | Up to and including 30 days ago. |
| `MEDIUM` | More than 30, through 180 days ago. |
| `LOW` | More than 180 days ago. |
| `null` | No last-push timestamp available. |

Future timestamps are treated as zero age. This is an explainable activity indicator, not a repository-quality score.

```mermaid
stateDiagram-v2
    [*] --> QUEUED: Durable submission
    QUEUED --> RUNNING: Atomic claim
    RUNNING --> COMPLETED: All items terminal
    RUNNING --> RETRYING: Retryable execution error or worker loss
    RETRYING --> RUNNING: Retry due and claimed
    RUNNING --> FAILED: Permanent error or exhausted attempts
```

Repository items are `PENDING`, `SUCCEEDED`, or `FAILED`. A job is `COMPLETED` when every item is terminal, even if some or all repositories failed. `FAILED` describes a job-level execution failure. Progress counts terminal items, not only successes.

## Reliability and recovery

| Failure or duplicate | Implemented behavior |
| --- | --- |
| HTTP submission retried | User-scoped idempotency key and normalized fingerprint return the existing job or reject conflicting reuse. |
| Database creation fails | Job, items, and outbox creation roll back together. |
| Broker publication fails | Outbox intent remains unpublished for a later publisher run. |
| Publication succeeds but bookkeeping fails | A later run may publish again; execution tolerates duplicate delivery through database claims. |
| Duplicate job message | An atomic claim prevents concurrent ownership of the same job. |
| Classified transient repository error | Retry within the item-attempt budget; exhausted or permanent failures become terminal item errors. |
| Classified transient job error | Close the attempt, schedule a durable retry, and resume only pending items on the next claim. |
| Worker dies | After lease expiry, reconciliation fails the old attempt with `WORKER_LOST`, clears ownership, and retries or terminally fails the job. |
| Old worker resumes | Token checks reject item, progress, completion, retry/failure, and lease writes from an obsolete execution. |
| Published work is lost while the job remains queued | Stale-queued reconciliation creates a dispatch when eligible and no unpublished dispatch already exists. |

The design uses **at-least-once delivery**. A fencing token controls who can persist results; it does not guarantee that an external HTTP request happens exactly once. Job-level retries preserve terminal item results.

### Current execution policy

| Setting | Current value |
| --- | --- |
| Maximum batch size | 100 repositories |
| Concurrent repository requests per job | 10 |
| Celery worker concurrency | 2 |
| Maximum repository attempts per execution | 3 |
| Maximum job attempts | 3 by default |
| Ordinary transient item retry delays | 1 second, then 2 seconds |
| Rate-limit retry delays | Provider delay initially; subsequent waits are at least twice the previous rate-limit wait |
| Job retry delays | 30 seconds, then 60 seconds |
| Worker lease duration | 10 minutes |
| Lease renewal interval | 60 seconds |
| Outbox publication schedule | Every 10 seconds |
| Expired-lease reconciliation | Every 60 seconds |
| Stale-queued reconciliation | Every 60 seconds, with a five-minute stale threshold |
| Maintenance batch limit | 100 candidates/messages |

These execution settings are currently defined in application code. `QUEUED` means durably accepted, not necessarily present in Redis. Reconciliation and publication are Celery tasks, so a live broker, Beat, and available worker capacity are required for automatic recovery. Recovery is eventual, not immediate at lease expiry.

GitHub redirects are followed for at most three hops. Each destination must remain on HTTPS `api.github.com`, without embedded credentials or a nonstandard port. Invalid or disallowed redirects become permanent repository errors.

## Observability

Application logs are JSON with UTC timestamps, levels, logger names, and event messages. Events carry relevant IDs and fields, including job/execution correlation, attempt numbers, repository retry delays, expected retry times, recovery status, and outbox message IDs. Successful transition and outbox-outcome events are emitted after database commit; logs are not an atomic audit ledger.

```bash
curl -sS http://localhost:8000/health/live
curl -sS http://localhost:8000/health/ready
curl -sS http://localhost:8000/metrics
```

Liveness does not query dependencies. Readiness checks PostgreSQL and returns `503` when unavailable; it does not certify broker, worker, or scheduler health. Metrics collection failures also return a generic `503`.

| Gauge | Meaning |
| --- | --- |
| `job_platform_pending_outbox_messages` | Unpublished outbox rows, including future-scheduled messages. |
| `job_platform_oldest_pending_outbox_age_seconds` | Age since creation of the oldest unpublished row; zero when empty and never negative. |
| `job_platform_expired_running_jobs` | Running jobs with a non-null lease expiry at or before collection time. |

Metrics are collected from PostgreSQL on each scrape and have no per-user, job, or repository labels.

## Development outside containers

Install Python 3.13 and create an environment:

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

On Windows, activate with `.venv\Scripts\activate` instead. Edit `.env` with a working `DATABASE_URL` and `JWT_SECRET`. When using Compose's PostgreSQL from the host, use `localhost:5433`; for an independently installed PostgreSQL instance, use its configured port. Host Celery processes use `redis://localhost:6379/0`.

Create the database before applying migrations; Alembic creates schema objects, not the database itself.

```bash
alembic upgrade head
alembic current
alembic check
```

Run the API, worker, and scheduler in separate terminals with the same application environment:

```bash
# Terminal 1
fastapi dev app/main.py
```

```bash
# Terminal 2
celery --app app.worker.celery_app:celery_app worker --loglevel=INFO
```

```bash
# Terminal 3
celery --app app.worker.celery_app:celery_app beat --loglevel=INFO
```

Run only one Beat scheduler for a given local environment. When replacing Compose application processes with host processes, stop the corresponding Compose API/worker/Beat services first. Redis and PostgreSQL can remain running.

Settings load from `.env`; exported environment variables take precedence. `DEBUG` defaults to false in code, but the development example enables it. `ACCESS_TOKEN_EXPIRE_MINUTES` defaults to 30. Use separate credentials and data stores for tests.

## Testing

| Suite | Coverage and infrastructure |
| --- | --- |
| `tests/unit` | Domain rules, provider HTTP mocks, handlers, worker coordination, formatting, and configuration. No live PostgreSQL, Redis, or GitHub required. |
| `tests/integration` | Real PostgreSQL transactions, ownership, idempotency, claims, retries, leases, recovery, outbox bookkeeping, and API responses. Broker publication and GitHub requests are mocked where used. |
| `tests/e2e` | API submission → outbox publisher → real Redis delivery → embedded Celery worker → persisted PostgreSQL results. GitHub HTTP responses are mocked. |

### Test environment

Install dependencies and copy the template:

```bash
cp .env.test.example .env.test
```

Create dedicated PostgreSQL databases for integration and E2E tests. Extend `.env.test` with the following keys, replacing the example credentials and ports with your local test configuration:

```dotenv
ENVIRONMENT=testing
DATABASE_URL=postgresql+psycopg://test_user:test_password@localhost:5432/async_job_processing_test
TEST_DATABASE_URL=postgresql+psycopg://test_user:test_password@localhost:5432/async_job_processing_test
E2E_DATABASE_URL=postgresql+psycopg://test_user:test_password@localhost:5432/async_jobs_e2e
JWT_SECRET=replace-with-a-long-random-test-only-secret
CELERY_BROKER_URL=redis://localhost:6379/15
E2E_BROKER_URL=redis://localhost:6379/15
```

Port 5432 above assumes a separately installed local PostgreSQL server. Use 5433 to target Compose's PostgreSQL, and create the test databases in that instance. Reserve Redis database 15 for tests; use another unused index if necessary. Both broker URLs must match before Celery is imported.

**Test fixtures create and delete application tables or rows. Never point test variables at a development database containing data you want to keep, or at a shared/live database.** Start with an empty dedicated E2E broker; an external worker must not consume its `jobs` queue.

Load the test environment before importing the application. For a trusted, shell-compatible `.env.test`, use:

```bash
set -a
. ./.env.test
set +a

pytest tests/unit
pytest tests/integration
pytest tests/e2e -v
```

Run the suites as separate commands. Integration fixtures use transaction/savepoint isolation or explicit cleanup depending on whether independent sessions are required. E2E fixtures use real commits and stop the embedded worker before database cleanup. The E2E happy-path test starts its own worker, invokes the publisher, and polls fresh database sessions with a bounded timeout; it does not start Beat or prove real-process crash recovery by itself.

### Lint and formatting

```bash
ruff check .
ruff format --check .
```

To apply formatting:

```bash
ruff format .
```

### Continuous integration

[GitHub Actions](.github/workflows/ci.yml) runs four jobs on pushes and pull requests:

1. Ruff lint/format checks and unit tests on Python 3.13.
2. PostgreSQL integration tests, preceded by `alembic upgrade head` on an empty database and `alembic check`.
3. A Docker image build.
4. E2E tests with isolated PostgreSQL and Redis services, migrations, and a ten-minute job timeout.

No live GitHub token is required by the automated suites. Migration checks run before table-creating test fixtures so those fixtures cannot hide incomplete migrations.

## Project layout

```text
app/
  api/            Routes, authentication dependencies, health and metrics endpoints
  core/           Settings, security, JSON logging, Prometheus rendering
  db/             SQLAlchemy base and sessions
  domain/         States, result types, retry policies, error classification
  models/         Users, jobs, repository items, attempts, outbox messages
  providers/      GitHub HTTP client and response validation
  repositories/   Database queries and persistence operations
  schemas/        API request and response models
  services/       Submission, execution, retry, publication, recovery, metrics
  worker/         Celery configuration, tasks, publication, heartbeat
alembic/          Schema migration history
tests/
  unit/
  integration/
  e2e/
.github/workflows/ CI configuration
```

## Security decisions

- The workload accepts repository identifiers, not arbitrary outbound URLs. GitHub hosts and redirect destinations are controlled by the application.
- Passwords are hashed with Argon2 via `pwdlib`. JWTs identify users; job reads enforce ownership.
- Submission idempotency is enforced by a database uniqueness constraint, not only an application pre-check.
- Batch size and repository concurrency are bounded. Known provider failures are classified, rather than blindly retrying every exception.
- Containers run as a non-root user. Local datastore ports bind to loopback; Docker build context excludes environment files and local caches.
- `.env`, `.env.compose`, and `.env.test` are local, ignored files. Keep tokens and credentials out of commits, example output, and logs.
- Operational endpoints are currently unauthenticated. Their accessibility must be considered before exposing the application publicly.

## Known limitations

- Submission rate limiting and public-demo abuse controls are not yet implemented. Authentication and batch bounds alone do not provide submission throttling.
- Long GitHub rate-limit waits keep a job `RUNNING` and occupy a Celery execution slot. Retry logs expose the selected delay and expected retry time; waits do not wake early when quota becomes available.
- Stale-message reconciliation currently targets `QUEUED` jobs. It does not redispatch a `RETRYING` job whose retry message was already marked published and then lost from the broker.
- Unknown/unclassified provider exceptions can escalate to job-level failure; handled repository errors are isolated to items.
- Beat and available worker capacity are needed to run maintenance. Leases and reconciliation do not provide instantaneous failover or exactly-once external requests.
- The E2E worker uses the `solo` pool in a thread. It validates real broker delivery, while production-style prefork execution and abrupt worker death require separate process-level checks.
- The metric set currently covers pending outbox state and expired leases. Request latency, execution-duration histograms, and lifecycle counters are not implemented.
- The workload is limited to repository batch analysis. There is no job cancellation, refresh-token flow, or repository-quality scoring.
