# dispatchr

Dispatchr is an experimental PostgreSQL-backed job queue for Go.

## Getting started

The bundled API uses local `DISPATCHR_*` configuration:

```sh
make run
```

The server listens on port `8080` by default. Set `DISPATCHR_SERVER_PORT` to
override it.

## Package API

Applications can use the public core API with their own configuration and
logging choices. PostgreSQL is an optional adapter in `dispatchr/postgres`.

```go
pool, err := postgres.NewPool(ctx, databaseURL)
if err != nil {
    return err
}
defer pool.Close()

store := postgres.NewStore(pool)
registry := dispatchr.NewRegistry()
registry.Register("send_email", dispatchr.HandlerFunc(sendEmail))

worker, err := dispatchr.NewWorker(store, registry,
    dispatchr.WithWorkerID("worker-1"),          // required; unique per worker
    dispatchr.WithLeaseDuration(30*time.Second), // optional; this is the default
    dispatchr.WithErrorReporter(func(err error) {
        logger.Error("worker error", "error", err)
    }),
)
if err != nil {
    return err
}

return worker.Run(ctx, time.Second)
```

The worker claims jobs, resolves their handler by job type, and records each
job as completed or failed. Current limits include polling-only workers and no
retries after a handler error.

## Delivery guarantees

- A worker holds each job for a lease and renews it while the handler runs.
- If a worker crashes or is shut down mid-job, the job runs again after the
  lease expires, if it has attempts left. A job abandoned on its last attempt
  currently stays `processing`.
- If a worker loses a lease, it cancels the handler's context and records
  nothing. Claim tokens stop it from overwriting the new owner's result.
- A job can therefore run more than once. **Make handlers idempotent.**
- A handler error marks the job `failed`.

```go
func sendEmail(ctx context.Context, job dispatchr.Job) error {
    // ctx stops the call if the lease is lost.
    // job.ID stays the same on a rerun, so the provider can ignore a repeat.
    return mailer.Send(ctx, job.ID, job.Payload)
}
```

`mailer` stands for your own email client. Preventing duplicate job
*submissions* is planned (Phase 5) and not yet available.

Run unit tests with `make unit-test` and PostgreSQL integration tests with
`make integration-test`.
