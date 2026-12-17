# orctor

A small container orchestrator written from scratch in Go: a manager, workers and a scheduler, built by hand to learn how systems like Kubernetes and Nomad work.

Not production ready, on purpose. Every part is small enough to read in one sitting.

```
          POST /tasks
               │
     ┌─────────▼──────────┐   every 1s    send queued work (retry with backoff + jitter)
     │      manager       │   every 5s    pull task state + stats from every worker
     │  scheduler · queue │   every 15s   health checks → restart after 3 failures in a row
     └───┬────────────┬───┘
   HTTP  │            │  HTTP
   ┌─────▼────┐  ┌────▼─────┐
   │ worker 1 │  │ worker 2 │   every 1s   start/stop queued tasks
   │  Docker  │  │  Docker  │   every 5s   inspect containers → mark crashed tasks Failed
   └──────────┘  └──────────┘
```

## What it does

- **Runs tasks as Docker containers** on one or more workers, behind a `Runtime` interface.
- **Schedules** through a `Filter → Score → Pick` interface. Round-robin today; capacity and allocations are tracked per node.
- **Reconciles**: the manager pulls each worker's view of its tasks and copies it back, so the manager's state follows reality.
- **Heals**: crashed tasks and tasks that fail their HTTP health check 3 times in a row are restarted on the same worker, at most 3 times.
- **Retries** failed sends with exponential backoff and full jitter, only for errors that could succeed later (network errors, 5xx).

## Run it

Needs Go 1.27+ and Docker.

```sh
go run ./cmd                                   # one worker on :5555, manager on :5556
go run ./cmd -manager-workers=host1:5555,host2:5555
```

Config comes from flags, then `ORCTOR_*` environment variables, then a `.env` file (see `.env.example`), then defaults.

```sh
curl -X POST localhost:5556/tasks -H "Content-Type: application/json" --data @examples/healthy.json
curl localhost:5556/tasks
curl -X DELETE localhost:5556/tasks/<task-id>
```

On Windows PowerShell, use `curl.exe`.

| API | Endpoints |
|---|---|
| manager `:5556` | `POST /tasks`, `GET /tasks`, `DELETE /tasks/{id}` |
| worker `:5555` | the same, plus `GET /stats` (CPU, memory, disk) |

## Demo: one dead worker, one sick task

The manager is given two workers, but only `:5555` exists. Three tasks are submitted: two healthy echo servers and one whose health check always returns 500 ([`examples/`](examples)).

```
manager: send task 34261975 to localhost:5599: dial tcp: connection refused
manager: sent task 34261975 to localhost:5555                ← retried after a backoff, rescheduled

task 34261975 running in container eea8a9801620
manager: task 34261975 unhealthy (1/3): GET :32769/healthfail: server replied 500
manager: task 34261975 unhealthy (2/3): GET :32769/healthfail: server replied 500
manager: task 34261975 unhealthy (3/3): GET :32769/healthfail: server replied 500
manager: restarted task 34261975 on localhost:5555 (restart 1 of 3)
task 34261975 running in container 3f9cea231e44             ← new container, new port
manager: task 34261975 unhealthy (1/3): GET :32771/healthfail: server replied 500
```

Both healthy tasks keep running with 0 restarts. The sick one is restarted every 3 failed checks until it reaches the limit.

## Design decisions

1. **Desired state vs actual state, joined by loops.** The API records what should run; loops on both sides move reality towards it and report back. A stale or missed update is corrected on the next pass instead of being trusted forever.
2. **Two kinds of health, at two levels.** The worker asks "is the process alive?" (Docker inspect). The manager asks "is it doing its job?" (HTTP check). A deadlocked process passes the first and fails the second.
3. **Unknown is not unhealthy.** Tasks are not checked during a 10 s startup grace or before their ports are known, and one failed check is not enough: it takes 3 in a row.
4. **Retry only what can change.** `httpjson.Retryable` retries when the worker gave no answer or a 5xx. A 4xx, or a stop for a task no worker owns, is dropped: the same request gives the same answer.
5. **Never hold a lock across I/O.** Loops take a snapshot, unlock, call Docker or HTTP, then relock and re-check before writing. Small state like the health failure counter lives in its own type with its own lock.
6. **Schedulers are pure.** `Filter` and `Score` take a task and nodes and return a decision, with no I/O, so they are tested with plain tables. Allocations are recounted from tasks, not incremented, so they cannot drift.

## Layout

```
cmd/                   wiring: config, runtime, worker, manager, HTTP servers
internal/
  config/              flags > env > .env > defaults
  task/                Task, TaskEvent, state machine
  runtime/docker/      Docker implementation of runtime.Runtime
  worker/              run loop, sync loop, HTTP API
  worker/client/       typed client the manager uses
  manager/             dispatch.go, sync.go, health.go, api.go
  scheduler/           Filter / Score / Pick, round-robin
  retry/               Backoff and Jitter
  httpjson/            JSON helpers, StatusError, Retryable
  node/ stats/ queue/
```

```sh
go test -race ./...
```

## What I'd do next

- **Circuit breaker per worker**, so the scheduler stops picking a worker that keeps failing instead of relying on retries landing elsewhere.
- **Reschedule tasks from a dead worker** to a healthy one, not only restart in place.
- **A visible "gave up" state** after the restart limit, and a `CrashLoopBackOff`-style growing delay instead of a flat cap.
- **Persistence** for the manager's state, and **gRPC with a pull model** (workers ask for work) instead of the manager pushing.

## Writing

The design is written up in a short series: [Building an orchestrator in Go](https://theaveasso.github.io/theaveasso/blog/orctor-what-is-an-orchestrator/).

Based on *Build an Orchestrator in Go (From Scratch)* by Tim Boring; retry and health ideas from *Building Resilient Distributed Systems* by Sam Newman.
