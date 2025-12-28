# Node.js Background Jobs Server (Elysia Version)

![Node.js](https://img.shields.io/badge/node-%3E%3D22-green)
![Elysia](https://img.shields.io/badge/elysia-1.4.x-purple)
![Background Jobs](https://img.shields.io/badge/jobs-queue-blue)
![Tailwind](https://img.shields.io/badge/tailwind-ui-yellow)
![TypeScript](https://img.shields.io/badge/typescript-5.x-blue)
![Render](https://img.shields.io/badge/render-deployed-brightgreen)

A **lightweight background job processing server** built with **Node.js 22**, **Elysia.js**, and **TypeScript**.

This project demonstrates how to build a **job queue system** with priority scheduling, retry logic, cron-like scheduled jobs, worker pool simulation, and a real-time monitoring dashboard — all in a **single-file server** with zero frontend build tooling.

Designed as a **pet-project**, **learning reference**, and **interview-ready infrastructure example**.

---

## ⚠️ Disclaimer

This is a **demonstration project**. Job processing is **simulated** with:
- Random delays (500ms–3000ms)
- 20% random failure rate
- Mock results

Not suitable for production use without significant modifications.

---

## Features

### Core Job Processing

#### Priority Queue

- Jobs sorted by priority level: `critical` > `high` > `normal` > `low`
- Secondary sorting by scheduled time (FIFO within same priority)
- Dynamic queue reordering on job insertion

#### Retry Logic with Exponential Backoff

- Configurable max retry attempts per job (default: 3)
- Exponential backoff delays: `1s → 2s → 4s → ...`
- Automatic requeueing on transient failures
- Permanent failure tracking after max retries exceeded

#### Worker Pool Simulation

- Configurable number of concurrent workers (default: 3)
- Per-worker statistics (processed / failed counts)
- Real-time worker status tracking (busy / idle)
- Job-to-worker assignment logging

#### Scheduled Jobs (Cron-like)

- Simple cron expression support (`* * * * *`, `*/5 * * * *`)
- Automatic job creation on schedule trigger
- Run count and last/next execution tracking

---

### Job Lifecycle Management

#### Job Statuses

- `pending` — waiting in queue
- `scheduled` — delayed execution
- `running` — currently processing
- `completed` — successfully finished
- `failed` — permanently failed after retries
- `cancelled` — manually cancelled

#### Job Metadata

- Unique auto-incrementing job ID
- Creation timestamp and scheduled run time
- Attempt counter and max retries
- Processing duration tracking
- Error message preservation

---

### Single-page Dashboard

- Served directly by the backend (no build step)
- Tailwind CSS via CDN

**Features:**

- Real-time queue and worker status (1s polling)
- Quick action buttons for common job types
- Bulk job enqueue (5 / 10 / 20 jobs)
- Custom job creation with priority selector
- Active, completed, and failed job lists
- **Retry All Failed** one-click action
- Performance metrics panel

Ideal for manual testing and demos.

---

### Observability & Statistics

#### Real-time Metrics

- Total enqueued / completed / failed counts
- Average processing time (running average)
- Success rate percentage
- Total retry count
- Server uptime

#### Health Check Endpoint

```
GET /health
```

Includes worker pool status and queue length.

#### Runtime Logging

- Structured job lifecycle logs
- Worker assignment visibility
- Retry and failure tracking

---

## Technology Stack

- Node.js >= 22
- Elysia.js 1.4.x
- @elysiajs/node
- @elysiajs/html
- TypeScript 5.x
- Tailwind CSS (CDN)
- Native `setInterval` for scheduling

No frontend frameworks.  
No bundlers.  
No build pipeline required.  
No external queue dependencies (Redis, RabbitMQ, etc.).

---

## Project Structure

```
nodejs-background-jobs-elysia/
├── server.ts      # Entire job server + dashboard in one file
├── package.json
└── README.md
```

---

## Installation & Running Locally

### 1. Clone the repository

```bash
git clone https://github.com/smart-developer1791/nodejs-background-jobs-elysia
cd nodejs-background-jobs-elysia
```

### 2. Install dependencies

```bash
npm install
```

### 3. Run in development mode

```bash
npm run dev
```

### 4. Open the dashboard

```
http://localhost:7070
```

---

## Configuration

| Variable | Description | Default |
|--------|-------------|---------|
| PORT | HTTP server port | 7070 |
| WORKER_COUNT | Number of concurrent workers | 3 |
| DEFAULT_MAX_RETRIES | Default retry attempts per job | 3 |
| RETRY_BASE_DELAY | Base delay for exponential backoff (ms) | 1000 |
| SCHEDULER_INTERVAL | Queue polling interval (ms) | 500 |

---

## API Endpoints

| Path | Method | Description |
|-----|--------|-------------|
| `/` | GET | Job monitoring dashboard |
| `/health` | GET | Health check with worker status |
| `/api/jobs` | POST | Enqueue a new job |
| `/api/jobs/:id` | GET | Get job by ID |
| `/api/jobs/:id` | DELETE | Cancel a pending job |
| `/api/jobs/retry-failed` | POST | Retry all failed jobs |
| `/api/state` | GET | Full server state |
| `/api/stats` | GET | Statistics only |

---

## API Usage Examples

### Enqueue a job

```bash
curl -X POST \
  -H "Content-Type: application/json" \
  -d '{"type":"email:send","priority":"high"}' \
  http://localhost:7070/api/jobs
```

**Response:**

```json
{
  "id": 1,
  "type": "email:send",
  "status": "pending",
  "priority": "high",
  "attempts": 0,
  "maxRetries": 3,
  "createdAt": 1735123456789,
  "runAt": 1735123456789
}
```

### Enqueue with delay

```bash
curl -X POST \
  -H "Content-Type: application/json" \
  -d '{"type":"report:generate","delay":5000}' \
  http://localhost:7070/api/jobs
```

### Enqueue with payload

```bash
curl -X POST \
  -H "Content-Type: application/json" \
  -d '{"type":"notification:push","payload":{"userId":123,"message":"Hello"},"priority":"critical"}' \
  http://localhost:7070/api/jobs
```

### Get job status

```bash
curl http://localhost:7070/api/jobs/1
```

### Cancel a pending job

```bash
curl -X DELETE http://localhost:7070/api/jobs/1
```

### Retry all failed jobs

```bash
curl -X POST http://localhost:7070/api/jobs/retry-failed
```

**Response:**

```json
{
  "success": true,
  "retriedCount": 3
}
```

---

## Health Check

```bash
curl http://localhost:7070/health
```

**Response:**

```json
{
  "status": "ok",
  "uptime": 125.432,
  "workers": {
    "total": 3,
    "busy": 2
  },
  "queue": 5,
  "timestamp": "2025-01-01T12:00:00.000Z"
}
```

---

## Supported Job Types (Simulated)

| Job Type | Simulated Result |
|---------|------------------|
| email:send | `{ messageId, delivered }` |
| report:generate | `{ reportId, pages }` |
| data:sync | `{ recordsSynced, conflicts }` |
| image:process | `{ width, height, format }` |
| notification:push | `{ sent, recipients }` |
| cleanup:temp | `{ filesDeleted, bytesFreed }` |
| webhook:call | `{ statusCode, responseTime }` |
| cache:warm | `{ keysWarmed, hitRate }` |

> ⚠️ Jobs have a **20% simulated failure rate** to demonstrate retry logic.

---

## Default Cron Jobs

| ID | Name | Schedule | Job Type |
|----|------|----------|----------|
| cleanup | Temp Cleanup | `*/5 * * * *` | cleanup:temp |
| healthcheck | Health Check | `* * * * *` | webhook:call |

---

## Retry Behavior

Jobs are retried up to `maxRetries` times (default: 3).

Exponential backoff:

- Attempt 1 failed → retry after **1s**
- Attempt 2 failed → retry after **2s**
- Attempt 3 failed → retry after **4s**

After max retries exceeded:

- Job marked as `failed`
- Moved to failed jobs list
- Available for manual retry via API or dashboard

---

## Design Notes

This job server is intentionally minimal and educational.

It focuses on:

- Correctness of queue semantics
- Readability and clear architecture
- Real-world background job patterns
- In-memory storage for simplicity
- Simulated processing delays (500ms–3000ms)

Designed to be **extended**, not scaled as-is.

---

## Production Considerations

If adapting this server for production:

- Replace in-memory queue with Redis, BullMQ, or PostgreSQL
- Add persistent job storage for crash recovery
- Implement graceful shutdown
- Add dead letter queue
- Add job timeouts and cancellation propagation
- Add structured logging (Pino, Winston)
- Add metrics export (Prometheus, StatsD)
- Implement idempotency keys
- Add per-job-type concurrency limits

---

## Purpose

This project is intentionally built as:

- a reference implementation of a Background Jobs Server using Elysia.js
- a clean, interview-ready infrastructure example
- a fast-to-run internal worker service

---

## Deploy in 10 seconds

[![Deploy to Render](https://render.com/images/deploy-to-render-button.svg)](https://render.com/deploy)
