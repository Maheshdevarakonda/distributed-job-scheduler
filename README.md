# Distributed Job Scheduler

A PostgreSQL-backed distributed job scheduler built with **Java 21**, **Spring Boot**, **PostgreSQL**, **Flyway**, **Docker Compose**, **JUnit 5**, and **Testcontainers**.

## Features

- **REST API**: Submit, inspect, cancel jobs, attach DAG dependencies, and inspect the dead-letter queue (DLQ).
- **Priority & Delayed Scheduling**: Higher-priority ready jobs (`scheduled_at <= NOW()`) run first.
- **DAG Dependencies with Cycle Detection**: Jobs wait in `BLOCKED` until all parent jobs reach `SUCCEEDED`; adding edges checks for cycles via BFS.
- **Multi-Worker Thread Pools**: Configurable fixed thread pool (`scheduler.worker-count`) per scheduler node.
- **Safe Concurrent Claiming**: Uses PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` so no two workers ever claim the same job.
- **Leases, Heartbeats, Reaper & Fencing Tokens**: Workers renew leases while running; a `LeaseReaper` reclaims jobs from dead workers; monotonic `fence_token` rejects stale/zombie completions.
- **Retries with Exponential Backoff & DLQ**: Failed or expired jobs retry with capped exponential backoff until `max_retries` is exhausted, then move to `DEAD`.
- **Idempotency Keys**: Unique partial index + `INSERT ... ON CONFLICT DO NOTHING` deduplicates concurrent duplicate submissions.
- **Graceful Shutdown**: Stops claiming new jobs and waits for in-flight jobs to finish before closing.
- **Indexed Queue Queries**: Partial PostgreSQL indexes keep polling, lease reaping, DLQ queries, and idempotency lookups fast.

---

## Architecture

```mermaid
flowchart LR
    Client["Client / Caller"] -->|"POST /api/jobs<br/>GET /api/jobs/{id}<br/>POST /cancel, /dependencies"| API["Spring Boot REST API<br/>(JobController + JobService)"]

    API -->|"ACID Insert + Idempotency +<br/>DAG Cycle Validation"| DB[("PostgreSQL 16<br/>jobs + job_dependencies<br/>Partial Indexes")]

    subgraph Node["Worker Node (JVM)"]
        WP["WorkerPool<br/>(N Worker Threads)"]
        HB["Heartbeat Scheduler<br/>(renewLease)"]
        LR["LeaseReaper<br/>(reapExpiredLeases)"]
    end

    WP -->|"1. Claim via FOR UPDATE SKIP LOCKED<br/>(increment fence_token)"| DB
    HB -->|"2. Extend lease_expires_at<br/>WHERE fence_token = ?"| DB
    WP -->|"3. Complete (fence_token check)<br/>+ Unblock DAG children"| DB
    LR -->|"4. Reclaim expired RUNNING jobs<br/>-> PENDING (backoff) or DEAD"| DB
```

### Job Lifecycle

```
  [Submit with unfinished parents] ──► BLOCKED ──(all parents SUCCEEDED)──► PENDING
  [Submit with no/done parents]    ───────────────────────────────────────► PENDING
                                                                               │
                                                    (Worker claims via SKIP LOCKED)
                                                                               ▼
  CANCELLED ◄──(cancel while PENDING/BLOCKED)── PENDING ◄──(retry/reap)── RUNNING
                                                                               │
                                                      ┌────────────────────────┴──────────────────────┐
                                                      ▼                                               ▼
                                                  SUCCEEDED                                  DEAD (DLQ)
                                            (fence_token matches)                       (retries exhausted)
```

---

## Key Design Decisions & Trade-Offs

| Decision | Choice | Alternative | Trade-Off (Why This Choice) |
| :--- | :--- | :--- | :--- |
| **Queue Store** | PostgreSQL (`FOR UPDATE SKIP LOCKED`) | Redis / RabbitMQ / Kafka | Single ACID database handles job state, idempotency, and DAG transitions in one transaction with zero dual-write bugs. Trade-off: lower peak throughput than Redis and small polling latency, which is fine for seconds-to-minutes background jobs. |
| **Data Access** | `JdbcClient` + Flyway SQL migrations | Spring Data JPA / Hibernate | Explicit SQL makes locking (`SKIP LOCKED`), partial indexes, and conditional `fence_token` updates completely transparent and predictable. Trade-off: manual row mapping instead of ORM generation. |
| **Stale Worker Protection** | Monotonic `fence_token` + DB `NOW()` | App-server clocks / no token | Checking `WHERE id = ? AND status = 'RUNNING' AND fence_token = ?` guarantees a stalled "zombie" worker cannot overwrite a newer worker's result. Using PostgreSQL `NOW()` avoids clock skew across nodes. |
| **Worker Concurrency** | 1 polling loop per worker thread | Single poller prefetching batches | A worker only claims a job when a thread is actually idle—natural backpressure with no in-memory queue whose leases could expire while waiting. |
| **Queue Indexing** | Partial indexes (`WHERE status = 'PENDING'`, `WHERE status = 'RUNNING'`) | Full-table composite indexes | Completed jobs remain in `jobs` for auditing without bloating the hot polling/reaper indexes. |
| **DAG Unblocking** | Set-based SQL `UPDATE` inside parent's completion tx | Periodic polling for `BLOCKED` jobs | Immediate, race-free unblocking (even for diamond DAGs where two parents finish simultaneously) without extra background scanners. |

---

## Database Schema & Indexes

Migrations live in `src/main/resources/db/migration/`:
- `V1__init_jobs.sql`: Core `jobs` table + partial index `idx_jobs_poll (priority DESC, scheduled_at ASC, created_at ASC) WHERE status = 'PENDING'`.
- `V2__add_worker_leases.sql`: Lease fields (`locked_by`, `lease_expires_at`, `fence_token`, `attempts`).
- `V3__fault_tolerance_and_dag.sql`: `max_retries`, `idempotency_key`, `job_dependencies` table, and partial indexes:
  - `idx_jobs_idempotency_key` (`UNIQUE` where `idempotency_key IS NOT NULL`)
  - `idx_jobs_lease_expired` (`WHERE status = 'RUNNING'`)
  - `idx_jobs_dead` (`WHERE status = 'DEAD'`)
  - `idx_job_deps_depends_on` on `job_dependencies (depends_on_job_id)`

---

## API Reference

| Method & Path | Description | Status Codes |
| :--- | :--- | :--- |
| `POST /api/jobs` | Submit a job (`type`, `payload`, `priority`, `delaySeconds`, `maxRetries`, `idempotencyKey`, `dependsOn`) | `201 Created`, `200 OK` (idempotent replay), `400 Bad Request` |
| `GET /api/jobs/{id}` | Get current job status, attempts, lease info, result, or error | `200 OK`, `404 Not Found` |
| `POST /api/jobs/{id}/cancel` | Atomically cancel a `PENDING` or `BLOCKED` job | `200 OK`, `409 Conflict`, `404 Not Found` |
| `POST /api/jobs/{id}/dependencies` | Add dependency `{"dependsOnJobId": "..."}` with cycle detection | `204 No Content`, `400 Bad Request` (cycle), `409 Conflict` |
| `GET /api/jobs/dlq?limit=50` | List dead-lettered (`DEAD`) jobs | `200 OK` |

---

## Running Locally

### 1. Run with Docker Compose
```bash
docker compose up --build
```
To scale multiple independent worker nodes against the same PostgreSQL instance:
```bash
docker compose up --build --scale scheduler=3
```

### 2. Run Tests (requires Docker for Testcontainers)
Run pure unit tests (no Docker required):
```bash
mvn test -Dtest="JobServiceTest,WorkerPoolUnitTest,DagValidatorUnitTest,RetryBackoffUnitTest"
```

Run the full suite including PostgreSQL Testcontainers integration, concurrency, fault-tolerance, and load tests (requires Docker running):
```bash
mvn test
```

Run only the Phase 4 load & failure tests to measure throughput on your machine:
```bash
mvn test -Dtest=Phase4LoadAndFailureIntegrationTest
```
Look for the `MEASURED_LOAD_TEST` log line in the test output for exact measured elapsed time and throughput (`jobs/sec`) on your hardware.
