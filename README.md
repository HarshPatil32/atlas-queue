# Atlas Queue

A PostgreSQL-backed job queue with a FastAPI control API and an async worker process. Jobs are submitted over HTTP, stored durably in Postgres, and claimed by workers using row-level locks with `FOR UPDATE SKIP LOCKED`. Claimed jobs are held under a time-limited lease that the worker renews with heartbeats; if a worker dies, a reaper hands its jobs back to the queue with exponential backoff, or moves them to a dead-letter state once their retry budget is used up. Postgres is the only moving part: there is no broker, no Redis, and no in-memory queue.

## Why I Built This

A job queue looks simple until more than one worker is pulling from it. Two workers can grab the same job. A worker can crash halfway through and leave a job stuck as "running" forever. A job can fail over and over and keep getting retried immediately. A client can retry a submission after a timeout and create a duplicate.

Atlas Queue is built to handle those cases directly, using Postgres as the source of truth instead of adding a separate broker. Every state transition is a single SQL statement guarded by the job's current status and owner, so the database decides who wins a race, and every attempt is recorded so you can see what happened to a job after the fact.

## Current State

This README describes what is on `main` today. The pieces below are built and tested; one is not wired up yet:

- **Built and wired into the worker loop:** worker registration and heartbeats, polling with idle backoff, concurrency-limited claiming with `SKIP LOCKED`, per-job lease heartbeats, the expired-lease reaper (retry with backoff or dead-letter), and graceful shutdown.
- **Built and tested, not yet called by the worker loop:** handler execution with per-job timeouts (`worker/execute.py`) and recording success/failure with retry-or-dead-letter (`worker/complete.py`). Right now a running worker claims jobs and keeps their leases alive, but does not execute a handler for them. No task handlers are registered in the repo yet.

## Architecture

```mermaid
flowchart TD
    CLIENT["Client"]
    API["FastAPI API<br/>/jobs /dead-letter /queues"]
    PG[("PostgreSQL<br/>jobs, job_attempts, workers")]
    subgraph WORKER["Worker process (python -m worker)"]
        LOOP["Poll loop<br/>worker heartbeat, idle backoff"]
        CLAIM["claim_jobs<br/>SELECT ... FOR UPDATE SKIP LOCKED"]
        LEASE["Lease heartbeat task<br/>one per claimed job"]
        REAP["Reaper<br/>expired leases -> retrying / dead_letter"]
        EXEC["execute_job + mark_job_succeeded/failed<br/>(built, not yet called by the loop)"]
    end

    CLIENT -->|HTTP| API
    API -->|insert / guarded update| PG
    LOOP --> CLAIM
    LOOP --> REAP
    CLAIM -->|running + lease| PG
    CLAIM --> LEASE
    LEASE -->|extend lease_expires_at| PG
    REAP -->|requeue with backoff or dead-letter| PG
    EXEC -.-> PG
```

| Component | Responsibility |
|---|---|
| **FastAPI API** (`api/`) | Submit, list, inspect, cancel, and retry jobs; browse, retry, and delete dead-lettered jobs; per-queue counts and stats. |
| **PostgreSQL** | The queue itself. `jobs` holds state, `job_attempts` holds per-attempt history, `workers` holds registered workers and their last heartbeat. Schema is managed with Alembic. |
| **Worker CLI** (`worker/cli.py`) | `python -m worker --queues ... --concurrency ... --name ...`; validates queue names and dedupes them. |
| **Poll loop** (`worker/app.py`) | Each tick: heartbeat the worker row, run the reaper if its interval has passed, claim up to the free concurrency slots, start a lease heartbeat for each new claim, and back off when nothing was claimed. |
| **Claiming** (`worker/claim.py`) | Selects due jobs across the worker's queues ordered by priority, locks them with `SKIP LOCKED`, and moves them to `running` with an owner, a lease, and an incremented attempt count in the same transaction. |
| **Lease heartbeat** | One asyncio task per claimed job that extends `lease_expires_at` every `LEASE_HEARTBEAT_INTERVAL_SECONDS`, as long as this worker still owns the job and the lease hasn't already expired. |
| **Reaper** | Cluster-wide sweep for `running` jobs whose lease has expired. Moves each to `retrying` (with backoff) or `dead_letter`, and records a failed attempt. |
| **Execution / completion** (`worker/execute.py`, `worker/complete.py`) | Looks up the handler for a `job_type` in the in-process registry, runs it under `asyncio.wait_for(timeout_seconds)`, and records success, or failure with retry-or-dead-letter. Tested, not yet called from the loop. |

## Job Lifecycle

```
            run_at in future
 POST /jobs ───────────────► scheduled ──┐
     │                                  │ next_run_at <= now
     └──────────────────────► queued ◄──┘
                                │ claim (SKIP LOCKED)
                                ▼
          ┌──────────────── running ────────────────┐
          │ success            │ failure / lease    │ graceful shutdown
          ▼                    │ expired            ▼
      succeeded                ▼                  queued (attempt not counted)
                    attempts < max_retries ?
                      yes: retrying (next_run_at = now + backoff) ──► claimed again
                      no:  dead_letter
```

| Status | Meaning |
|---|---|
| `queued` | Ready to be claimed. |
| `scheduled` | Submitted with a future `run_at`. Claimable once `next_run_at <= now()`; the API reports it as `queued` once it's due. |
| `running` | Claimed by a worker that holds a lease on it. |
| `retrying` | Failed or lease expired with retries left; claimable again once its backoff delay passes. |
| `succeeded` | Handler finished successfully. |
| `dead_letter` | Retries exhausted. Stays here until retried or deleted through the dead-letter API. |
| `cancelled` | Cancelled through the API before it ran. |
| `failed` | Defined in the schema and accepted by `POST /jobs/{id}/retry`, but no code path currently sets it; exhausted jobs go to `dead_letter`. |

## Reliability Model

| Scenario | System Behavior | Why |
|---|---|---|
| Two workers poll the same queue | Each claim runs `SELECT id ... FOR UPDATE SKIP LOCKED` then updates those rows to `running` in the same transaction; rows locked by another worker are skipped, not waited on | No double claims, and workers don't block each other |
| Worker crashes mid-job | Its lease stops being renewed; the next reaper pass from any worker finds `running` jobs with `lease_expires_at < now()` and moves them to `retrying` or `dead_letter`, recording a `failed` attempt with `lease expired: worker did not renew in time` | A crash has no disconnect signal, so ownership has to expire on its own |
| Slow but healthy job | The per-job heartbeat keeps pushing `lease_expires_at` forward | The lease bounds how long a dead worker can hold a job, not how long a job can run |
| Lease renewal after the lease already expired | `extend_lease` only updates if the worker still owns the job *and* the lease is still in the future, so it returns false and the heartbeat stops | A worker that was paused past its lease can't take a job back after the reaper may have handed it out |
| Job fails with retries left | Status `retrying`, `next_run_at = now() + backoff(attempts)`, `last_error` kept, attempt recorded | Spreads retries out instead of hammering a failing dependency |
| Job fails with no retries left | Status `dead_letter`, `failed_at` and `dead_lettered_at` set | Keeps the job and its history around for inspection instead of dropping it |
| Handler exceeds `timeout_seconds` | `execute_job` cancels it via `asyncio.wait_for` and returns a `JobTimeoutError` failure | A hung handler can't hold a slot forever |
| Unknown `job_type` | `execute_job` returns an `UnknownJobTypeError` failure instead of raising | Treated like any other failure, so it goes through retry/dead-letter |
| Worker gets SIGINT/SIGTERM | Stops claiming, cancels lease heartbeats, returns its `running` jobs to `queued` with `attempts` decremented, records a `cancelled` attempt, marks itself `offline` | A planned shutdown shouldn't burn a retry |
| Client resubmits the same job | Unique `(queue, idempotency_key)`; a repeat `POST /jobs` returns the existing job with `200` instead of `201` | Safe client retries after a timeout |
| Completion races with the reaper | `mark_job_succeeded` / `mark_job_failed` only update rows where `locked_by` is still this worker | A worker that lost its job can't overwrite the new owner's state |

## Key Engineering Decisions

### Postgres as the queue
Jobs, attempts, and workers all live in Postgres. That gives durability, transactions, and row locks for free, and makes the whole system's state queryable with plain SQL. The tradeoff is throughput: polling a table is slower than a broker push. For a queue whose main concerns are correctness and visibility, that's the right trade.

### `SKIP LOCKED` claiming
`claim_jobs` selects due job IDs with `FOR UPDATE SKIP LOCKED`, ordered by `priority DESC, next_run_at, created_at`, limited to the worker's free slots, then updates them to `running` in the same transaction. Concurrent workers each get a disjoint set of rows without waiting on each other's locks. The partial index `ix_jobs_queue_status_priority_next_run_at` (`WHERE status IN ('queued','scheduled','retrying')`) matches the claim query's filter and sort order.

### Leases instead of "running forever"
A claim sets `locked_by`, `locked_at`, and `lease_expires_at = now() + LEASE_TTL_SECONDS` (default 30s). Each claimed job gets its own heartbeat task that renews the lease every `LEASE_HEARTBEAT_INTERVAL_SECONDS` (default 10s; config validation requires it to be less than the TTL). All times come from the database's `now()`, not the worker's clock, so clock skew between machines doesn't affect lease checks.

### Reaper runs inside every worker
There's no separate supervisor process. Every worker runs the reaper on its own interval (`REAPER_INTERVAL_SECONDS`, default 30s), and the reaper uses `SKIP LOCKED` too, so several workers reaping at once don't conflict. Each update re-checks `status = 'running' AND lease_expires_at < now()` so a job whose lease was renewed between the select and the update is left alone. `attempts` is incremented at claim time, so the reaper doesn't increment it again.

### Exponential backoff, two kinds
- **Retry backoff** (`core/backoff.py`): `delay = base * multiplier^(attempt - 1)`, capped at a max, with optional ± jitter. Defaults (10s base, ×3, 300s cap, no jitter) give 10s, 30s, 90s, 270s, then 300s.
- **Idle poll backoff**: when a poll claims nothing, the worker's sleep grows by `POLL_BACKOFF_MULTIPLIER` up to `POLL_BACKOFF_MAX_SECONDS`, and resets to `POLL_INTERVAL_SECONDS` as soon as it claims something. Idle workers don't hammer the database.

### Concurrency limit counted from the database
Before claiming, the worker counts jobs it owns that are `running` with an unexpired lease, and only claims `concurrency - in_flight`. The limit comes from database state rather than an in-memory counter.

### Guarded, single-statement state transitions
Cancel, retry, dead-letter retry, and delete are each one `UPDATE`/`DELETE ... WHERE id = :id AND status IN (...) RETURNING`. If nothing comes back, the endpoint looks the job up only to choose between `404` (doesn't exist) and `409` (wrong status). There's no read-then-write window for a worker to slip into.

### Attempt history as its own table
Every finished attempt (success, failure, lease expiry, shutdown release) is a row in `job_attempts` with worker, attempt number, status, error, and runtime. The `jobs` row only holds current state. `GET /dead-letter/{id}` returns the job with its full attempt history.

## API

| Method | Endpoint | Purpose |
|---|---|---|
| `POST` | `/jobs` | Submit a job. `201` on create; `200` with the existing job if `(queue, idempotency_key)` already exists. A future `run_at` creates it as `scheduled`. |
| `GET` | `/jobs` | List jobs, newest first. Filters: `queue`, `status`, `job_type`; paging: `limit` (1–100, default 50), `offset`. |
| `GET` | `/jobs/{job_id}` | One job; `404` if unknown. |
| `POST` | `/jobs/{job_id}/cancel` | Cancel a `queued`, `scheduled`, or `dead_letter` job; `409` from any other status (including `running`). |
| `POST` | `/jobs/{job_id}/retry` | Requeue a `failed` or `dead_letter` job immediately with `attempts` reset to 0; `409` otherwise. |
| `GET` | `/dead-letter` | List dead-lettered jobs, most recently dead-lettered first. Filters: `queue`, `job_type`; `limit`/`offset`. |
| `GET` | `/dead-letter/{job_id}` | Dead-lettered job plus its `attempt_history`; `409` if the job isn't dead-lettered. |
| `POST` | `/dead-letter/{job_id}/retry` | Requeue a dead-lettered job immediately with `attempts` reset to 0. |
| `DELETE` | `/dead-letter/{job_id}` | Delete a dead-lettered job (attempts cascade); `204`. |
| `GET` | `/queues` | Every queue that has jobs, with its job count; `limit`/`offset`. |
| `GET` | `/queues/{queue_name}` | Job count for one queue; `404` if it has no jobs. |
| `GET` | `/queues/{queue_name}/stats` | Per-status counts, `depth` (`queued` + `scheduled` + `retrying`), and the oldest pending job. |

Interactive docs are at `/docs` while the API is running.

Submit request (`JobCreateRequest`; unknown fields are rejected):

| Field | Default | Rules |
|---|---|---|
| `queue` | `default` | 1–64 chars, lowercase letters, digits, `.`, `_`, `-`, must start with a letter or digit |
| `job_type` | required | 1–255 chars |
| `payload` | `{}` | JSON object, at most 256 KB serialized |
| `priority` | `0` | -1000 to 1000; higher is claimed first |
| `max_retries` | `3` | >= 0 |
| `run_at` | none | Timezone-aware datetime; sets status `scheduled` |
| `idempotency_key` | none | 1–255 chars, unique per queue |
| `timeout_seconds` | `60` | > 0 |

Example `GET /queues/emails/stats` response:

```json
{
  "queue": "emails",
  "depth": 1,
  "status_counts": {
    "queued": 1, "scheduled": 0, "running": 0, "succeeded": 0,
    "failed": 0, "retrying": 0, "dead_letter": 0, "cancelled": 0
  },
  "oldest_job": {
    "job_id": 1,
    "job_type": "send_email",
    "status": "queued",
    "created_at": "2026-12-03T09:45:40.037445Z",
    "run_at": "2026-12-03T09:45:40.037445Z"
  }
}
```

## Data Model

| Table | Key columns | Notes |
|---|---|---|
| `jobs` | `id`, `queue`, `job_type`, `payload_json` (JSONB), `status`, `priority`, `attempts`, `max_retries`, `next_run_at`, `timeout_seconds`, `idempotency_key`, `locked_by`, `locked_at`, `lease_expires_at`, `last_error`, `created_at`, `updated_at`, `completed_at`, `failed_at`, `dead_lettered_at` | `CHECK` on `status`; unique `(queue, idempotency_key)`; partial claim index on `(queue, priority DESC, next_run_at, created_at)`; index on `(status, lease_expires_at)` for the reaper |
| `job_attempts` | `id`, `job_id` (FK, cascade delete), `worker_id`, `attempt_number`, `started_at`, `finished_at`, `status`, `error_message`, `runtime_ms` | Unique `(job_id, attempt_number)`; status is `running`, `succeeded`, `failed`, or `cancelled` |
| `workers` | `id`, `worker_name` (unique), `hostname`, `queues` (JSONB), `status`, `last_heartbeat_at`, `started_at`, `current_job_id` | Upserted on worker start; `idle` / `running` / `offline` |

Migrations live in `migrations/versions/` (seven revisions, from `create_jobs_table` through `add_dead_lettered_at_to_jobs`).

## Testing

With a live test Postgres running, 481 tests pass (`make test`). Without one, the tests that need a database skip themselves with a message saying how to start it, and the rest (325) still run.

| Category | Files | Covers |
|---|---|---|
| Core / unit | `test_config.py`, `test_backoff.py`, `test_logging.py`, `test_registry.py`, `test_schemas.py`, `test_models.py`, `test_db.py` | Settings validation, backoff math and caps, structured logging context, handler registry, request/response validation, ORM constraints and indexes |
| API (no database) | `test_api_jobs.py`, `test_api_dead_letter.py`, `test_api_queues.py` | Routing, validation errors, status codes, response shapes |
| API (live Postgres) | `test_api_jobs_*_live.py`, `test_api_dead_letter_live.py`, `test_api_queues_live.py` | Create/idempotency, list filters, cancel and retry transitions, dead-letter flows, queue stats against a real database |
| Claiming and leases | `test_worker_claim.py` | Priority ordering, due-time filtering, `SKIP LOCKED` skipping a row locked by another transaction, concurrent claims never double-claiming, lease extension rules, reaper retry vs. dead-letter, shutdown release |
| Execution / completion | `test_worker_execute.py`, `test_worker_complete.py` | Handler results, exceptions, unknown job types, timeouts, cancellation propagation; success/failure recording and ownership checks |
| Worker process | `test_worker_app.py`, `test_worker_cli.py` | Registration upsert, heartbeats, poll loop and idle backoff, concurrency limit, graceful shutdown; CLI parsing and validation |
| Migrations | `test_migrations.py` | `upgrade head` and `downgrade base` against live Postgres, offline SQL generation, revision template |

CI (`.github/workflows/ci.yml`) runs `ruff check`, `black --check`, `mypy core`, and `pytest` on Python 3.12 against a Postgres 16 service container.

## Running the Project

Requires Python 3.12+ and Docker (for Postgres).

```bash
git clone https://github.com/HarshPatil32/atlas-queue.git
cd atlas-queue

python3.12 -m venv .venv
make install            # pip install -e ".[dev]" into .venv
```

Start Postgres. The repo ships a test database container on port `5434`; for running the API and worker locally, you can create a second database in the same container:

```bash
./scripts/dev-test-postgres.sh up
docker compose -f docker-compose.test.yml exec postgres-test createdb -U atlas atlas_queue

cp .env.example .env
# set DATABASE_URL=postgresql+asyncpg://atlas:atlas@localhost:5434/atlas_queue
make migrate            # alembic upgrade head
```

Run the API:

```bash
.venv/bin/uvicorn api.main:app --port 8000
```

Submit and inspect jobs:

```bash
curl -X POST localhost:8000/jobs -H 'content-type: application/json' \
  -d '{"queue": "emails", "job_type": "send_email", "payload": {"to": "a@example.com"}, "priority": 5, "idempotency_key": "welcome-42"}'

curl -X POST localhost:8000/jobs -H 'content-type: application/json' \
  -d '{"job_type": "report", "run_at": "2030-01-01T00:00:00Z"}'

curl 'localhost:8000/jobs?queue=emails&status=queued'
curl localhost:8000/queues/emails/stats
curl -X POST localhost:8000/jobs/1/cancel
curl localhost:8000/dead-letter
```

Run a worker in a second terminal:

```bash
.venv/bin/python -m worker --queues emails,default --concurrency 4 --name worker-1
```

`--queues` takes comma- or space-separated names (default `default`), `--concurrency` defaults to `WORKER_CONCURRENCY`, and `--name` defaults to `<hostname>-<pid>`. Stop it with Ctrl+C to see the graceful-shutdown release.

Run the tests:

```bash
./scripts/dev-test-postgres.sh up     # Postgres on localhost:5434
make test
./scripts/dev-test-postgres.sh down   # stop and remove the volume
```

Live tests use `postgresql+asyncpg://atlas:atlas@localhost:5434/atlas_queue_test` unless `LIVE_MIGRATIONS_TEST_DATABASE_URL` is set. Other `make` targets: `lint`, `format`, `typecheck`, `check` (lint + typecheck), and `migration MSG="..."` (autogenerate a revision).

### Configuration

Settings are read from the environment or `.env` and validated on startup (`core/config.py`):

| Variable | Default | Meaning |
|---|---|---|
| `DATABASE_URL` | required | `postgresql+asyncpg://...` |
| `LEASE_TTL_SECONDS` | `30` | How long a claim is valid without renewal |
| `LEASE_HEARTBEAT_INTERVAL_SECONDS` | `10.0` | How often a worker renews each job's lease; must be less than the TTL |
| `POLL_INTERVAL_SECONDS` | `1.0` | Poll interval when jobs are available |
| `POLL_BACKOFF_MULTIPLIER` / `POLL_BACKOFF_MAX_SECONDS` | `2.0` / `30.0` | Idle poll backoff growth and cap |
| `RETRY_BACKOFF_BASE_SECONDS` / `RETRY_BACKOFF_MULTIPLIER` / `RETRY_BACKOFF_MAX_SECONDS` | `10.0` / `3.0` / `300.0` | Retry delay formula; max must be >= base |
| `RETRY_BACKOFF_JITTER_RATIO` | `0.0` | ± fraction of jitter applied to retry delays (0.0–1.0) |
| `REAPER_INTERVAL_SECONDS` | `30.0` | How often each worker sweeps for expired leases |
| `WORKER_CONCURRENCY` | `4` | Default job slots per worker |
| `LOG_LEVEL` / `LOG_FORMAT` | `INFO` / `json` | structlog output; `console` for human-readable logs |

## Project Structure

```
atlas-queue/
├── api/
│   ├── main.py            # FastAPI app; mounts the three routers
│   ├── jobs.py             # /jobs: create (idempotent), list, get, cancel, retry
│   ├── dead_letter.py       # /dead-letter: list, detail with attempts, retry, delete
│   ├── queues.py             # /queues: list, get, stats
│   └── deps.py                # DB session dependency
├── core/
│   ├── models.py          # Job, JobAttempt, Worker ORM models and status enums
│   ├── schemas.py          # Pydantic request/response models, queue name rules, limits
│   ├── config.py            # Settings from env with validation
│   ├── db.py                 # Async engine and session factory
│   ├── backoff.py             # Exponential retry backoff with cap and jitter
│   ├── registry.py             # job_type -> async handler registry
│   └── logging.py               # structlog setup, request/worker context binding
├── worker/
│   ├── __main__.py        # `python -m worker` entrypoint
│   ├── cli.py              # --queues / --concurrency / --name parsing
│   ├── app.py               # Registration, poll loop, lease heartbeats, shutdown
│   ├── claim.py              # SKIP LOCKED claim, lease extension, reaper, shutdown release
│   ├── execute.py             # Run a handler with a timeout
│   └── complete.py             # Record success or failure (retry / dead-letter)
├── migrations/             # Alembic env and revisions
├── tests/                   # Unit, API, live-Postgres, worker, and migration tests
├── scripts/dev-test-postgres.sh   # up / down / status for the test database
├── docker-compose.test.yml        # Postgres 16 on localhost:5434
├── Makefile                        # install / test / lint / format / typecheck / migrate
└── pyproject.toml
```

## Tech Stack

Python 3.12, FastAPI, Uvicorn, SQLAlchemy 2.0 (async) with asyncpg, PostgreSQL 16, Alembic, Pydantic v2 / pydantic-settings, structlog, pytest / pytest-asyncio, httpx (ASGI test client), ruff, black, mypy, pre-commit, GitHub Actions.

## Design Scope / Tradeoffs

- **Polling, not push.** Workers poll Postgres rather than using `LISTEN/NOTIFY`. Idle backoff keeps that cheap; the cost is up to one poll interval of pickup latency.
- **Running jobs can't be cancelled.** Cancel only applies to jobs that haven't been claimed (or are dead-lettered). Stopping in-flight work would need a signal from the worker side.
- **Worker rows aren't expired.** A worker that crashes keeps `status = 'running'` in `workers`; its *jobs* are recovered through lease expiry, but nothing marks the worker row itself offline.
- **Handlers are in-process.** The registry maps `job_type` strings to async functions imported into the worker process. There's no auto-discovery, and no handlers are registered in the repo yet.
- **At-least-once.** A job whose lease expires while its handler is actually still running can be claimed and run again, so handlers need to be idempotent. The `locked_by` check on completion keeps the stale worker from overwriting the new owner's result, but it can't undo side effects.

---

Harsh Patil, 2027
