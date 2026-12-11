# Dispatchr Architecture

## Purpose

Dispatchr is a distributed job queue with PostgreSQL as its initial and default backend. Clients submit background work through an HTTP API; workers claim and execute that work outside the request path.

The initial goal is a durable, single-worker queue. The architecture must then support multiple independent workers without allowing them to claim the same job concurrently.

Dispatchr's core is storage-backend agnostic. PostgreSQL is the first implementation because it provides durable storage, transactional business-data writes, safe claims, and status queries in one system.

## Initial architecture

```text
                CLIENT
                   |
                   v
               HTTP API
                   |
                   v
              POSTGRESQL
                   ^
                   |
          +--------+--------+
          |        |        |
          v        v        v
        Worker 1 Worker 2 Worker 3
```

The API and a worker may initially run in the same executable, but they have separate responsibilities and can later scale independently.

## Storage adapters

The core queue depends on a storage contract rather than PostgreSQL-specific types or SQL. The contract includes durable enqueueing, status lookup, atomic claiming, lease renewal, and completion/failure recording. Idempotency support is planned.

```text
Dispatchr core -> Store contract -> PostgreSQL adapter (default)
                                -> Redis adapter      (future)
                                -> MySQL/Mongo adapter (future)
```

Every adapter must preserve Dispatchr's observable guarantees. Backend-specific optimisations, such as Redis consumer groups or PostgreSQL row locking, remain inside that adapter.

## Components

| Component | Responsibility |
| --- | --- |
| HTTP API | Validates submissions, persists jobs, and exposes job status. |
| Storage adapter | Stores job records durably and coordinates worker claims. PostgreSQL is the default adapter. |
| Worker | Claims eligible jobs, invokes handlers, and records outcomes. |
| Handler registry | Maps a job type, such as `send_email`, to Go code. |

## Durable acceptance

The API inserts a job through the configured storage adapter and commits it before returning a job ID. A successful submission response means the job is durably recorded; it does not mean the work has completed.

```text
POST /jobs -> validate -> insert job -> commit -> return job ID
```

## Current job lifecycle

This diagram shows only the behaviour implemented in the current version.

```mermaid
flowchart TB
    Submitted((Job submitted)) --> Pending["Pending"]
    Pending -->|"A worker takes the job"| Processing["Processing"]
    Processing -->|"Work succeeds"| Completed["Completed"]
    Processing -->|"Work fails or no handler exists"| Failed["Failed"]
    Processing -->|"Lease expires, attempts remain"| Processing
    Completed --> End((End))
    Failed --> End
```

- `pending`: accepted and eligible for a worker.
- `processing`: claimed by one worker, which holds a lease on it.
- `completed`: the handler succeeded and completion was persisted.
- `failed`: the handler failed, or no handler was registered for its type.

Future phases add retry, delayed, priority, and dead-letter transitions.

## Worker discovery and claiming

Workers use a pull model: each worker asks the configured storage adapter for one eligible job. PostgreSQL implements this with a row lock and changes the selected job to `processing` in the same short transaction.

```sql
SELECT id
FROM jobs
WHERE (status = 'pending'
       OR (status = 'processing' AND lease_expires_at <= NOW()))
  AND attempts < max_attempts
ORDER BY created_at, id
FOR UPDATE SKIP LOCKED
LIMIT 1;
```

`FOR UPDATE SKIP LOCKED` lets concurrent workers skip jobs already being claimed by another worker. The worker commits its claim before executing the handler, so slow external work never holds a database transaction open.

## Current delivery behaviour

Dispatchr already guarantees durable acceptance: once `POST /jobs` succeeds,
the job is stored in PostgreSQL and survives an API restart.

Execution is at-least-once for jobs with attempts left: an expired lease makes
an abandoned job eligible again. That prevents silent loss, but means a handler
may run more than once after a crash.

## Leases, heartbeats and claim tokens

Each claim records the worker ID, a lease expiry, a new claim token, and one more
attempt. Lease times use the database clock.

While the handler runs, the worker renews the lease every third of its duration
(30 seconds by default). Renewal, completion and failure all require the current
claim token, so a worker that has been replaced cannot change the job. When a
worker finds that it has lost a lease, it cancels the handler's context and
records nothing. Cancellation is cooperative.

## Idempotent handlers

Handlers must make repeated execution safe. Each business operation uses a stable idempotency key, for example:

```text
invoice:order_123
```

The handler enforces uniqueness for that key, for example with a unique constraint in its own database, so a rerun finds the existing invoice rather than creating a second one. When an external provider supports idempotency keys, use the same stable key there. Dispatchr does not yet deduplicate job submissions; that is planned (Phase 5).

```text
atomic claim prevents two workers from claiming the same job at once
idempotency prevents retry duplicate effects
```

## Known limits and future phases

A job abandoned on its last attempt stays `processing`. A handler error marks the
job `failed` with no retry.

Later phases add retries with exponential backoff, a dead-letter state, and
submission deduplication.

## API contract

```text
POST /jobs       submit durable background work
GET  /jobs/{id}  retrieve status, attempts, result, or error
```

The API returns job status from the configured storage adapter; clients do not infer completion from successful submission.

## Component architecture

```mermaid
flowchart TD
    Client["Client application"] -->|"Submit a job"| API["Job API"]
    API -->|"Save as pending"| Storage[("Job storage<br/>PostgreSQL")]

    Storage -->|"Give one pending or abandoned job"| Worker["Background worker"]
    Worker -->|"Run the job"| Handler["Application job handler"]
    Handler -->|"Success or error"| Worker
    Worker -->|"Record completed or failed"| Storage

    Client -. "Check job status" .-> API
    API -. "Read job status" .-> Storage
```
