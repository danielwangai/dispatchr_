package dispatchr

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	// ErrInvalidPollInterval indicates that a worker would otherwise busy-loop.
	ErrInvalidPollInterval = errors.New("worker poll interval must be greater than zero")
	// ErrStoreRequired indicates that a worker has no job persistence dependency.
	ErrStoreRequired = errors.New("job store is required")
	// ErrRegistryRequired indicates that a worker has no handlers to resolve jobs.
	ErrRegistryRequired = errors.New("handler registry is required")
	// ErrWorkerIDRequired indicates that a worker has no stable identity.
	ErrWorkerIDRequired = errors.New("worker id is required")
	// ErrInvalidConcurrency indicate that a worker has set a wrong concurrency of zero
	ErrInvalidConcurrency = errors.New("worker concurrency must be greater than zero")
	// ErrInvalidLeaseDuration indicates a lease duration of zero or less.
	ErrInvalidLeaseDuration = errors.New("worker lease duration must be greater than zero")
)

const defaultLeaseDuration = 30 * time.Second

// Worker claims jobs from a Store and processes them with registered handlers.
type Worker struct {
	store         Store
	registry      *Registry
	id            string
	concurrency   int
	leaseDuration time.Duration
	reportError   func(error)
	wait          func(context.Context, time.Duration) bool
}

// WorkerOption configures a Worker.
type WorkerOption func(*Worker)

// WithErrorReporter receives unexpected store and transition errors before the
// worker retries. Applications can forward them to any logging provider.
func WithErrorReporter(reporter func(error)) WorkerOption {
	return func(worker *Worker) {
		if reporter != nil {
			worker.reportError = reporter
		}
	}
}

// WithWorkerID assigns a stable identity to a worker.
func WithWorkerID(id string) WorkerOption {
	return func(worker *Worker) {
		worker.id = id
	}
}

// WithConcurrency limits how many jobs a worker processes simultaneously.
func WithConcurrency(limit int) WorkerOption {
	return func(worker *Worker) {
		worker.concurrency = limit
	}
}

// WithLeaseDuration sets how long a claimed job remains owned before it may
// be recovered by another worker.
func WithLeaseDuration(duration time.Duration) WorkerOption {
	return func(worker *Worker) {
		worker.leaseDuration = duration
	}
}

// NewWorker creates a worker with a Store and handler Registry.
func NewWorker(store Store, registry *Registry, options ...WorkerOption) (*Worker, error) {
	if store == nil {
		return nil, ErrStoreRequired
	}
	if registry == nil {
		return nil, ErrRegistryRequired
	}

	worker := &Worker{
		store:         store,
		registry:      registry,
		concurrency:   1,
		leaseDuration: defaultLeaseDuration,
		reportError:   func(error) {},
		wait:          waitForNextPoll,
	}

	for _, option := range options {
		option(worker)
	}

	if worker.id == "" {
		return nil, ErrWorkerIDRequired
	}

	if worker.concurrency <= 0 {
		return nil, ErrInvalidConcurrency
	}

	if worker.leaseDuration <= 0 {
		return nil, ErrInvalidLeaseDuration
	}
	return worker, nil
}

// RunOnce claims and processes one job, in four steps:
//
//  1. Claim a job. The claim gives us a lease (ownership that expires) and a
//     claim token (proof that the ownership is ours).
//  2. Find the handler for the job's type.
//  3. Run the handler while a heartbeat keeps the lease alive.
//  4. Record the outcome, but only if we still own the job.
//
// A handler error is saved on the job and is not returned to the caller. The
// returned error is about the queue itself: claiming, losing the lease, or
// saving the outcome.
func (w *Worker) RunOnce(ctx context.Context) error {
	// Step 1: claim.
	job, err := w.store.ClaimNext(ctx, w.id, w.leaseDuration)
	if err != nil {
		return fmt.Errorf("claim next job: %w", err)
	}
	// Renew, Complete and Fail all need the token, so we cannot go on without it.
	if job.ClaimToken == nil || *job.ClaimToken == "" {
		return fmt.Errorf("claimed job %s has no claim token", job.ID)
	}

	// Step 2: find the handler.
	handler, err := w.registry.HandlerFor(job.Type)
	if err != nil {
		return w.recordFailure(ctx, job, fmt.Errorf("find handler for job type %q: %w", job.Type, err))
	}

	// Step 3: run it.
	handleErr, leaseErr := w.runWithHeartbeat(ctx, handler, job)

	// Step 4: record the outcome.
	//
	// Check the lease first. If we lost it, another worker may be running this
	// job right now, so we write nothing, whatever our handler returned.
	if leaseErr != nil {
		return fmt.Errorf("job %s stopped after losing its lease: %w", job.ID, leaseErr)
	}
	if handleErr != nil {
		return w.recordFailure(ctx, job, fmt.Errorf("run handler for job type %q: %w", job.Type, handleErr))
	}
	if err := w.store.Complete(ctx, job.ID, *job.ClaimToken); err != nil {
		return fmt.Errorf("complete job %s: %w", job.ID, err)
	}
	return nil
}

// runWithHeartbeat runs the handler on this goroutine and renews the job's
// lease on a second one. Without renewal, a job that runs longer than the lease
// would look abandoned and another worker would start it too.
//
// It returns two separate errors: what the handler returned (handleErr), and
// why the lease was lost, or nil if we kept it (leaseErr).
func (w *Worker) runWithHeartbeat(ctx context.Context, handler Handler, job Job) (handleErr, leaseErr error) {
	// A child context just for the handler, so the heartbeat can tell the
	// handler to stop without cancelling the whole worker. The handler can call
	// context.Cause(ctx) to find out why it was stopped.
	handlerCtx, cancelHandler := context.WithCancelCause(ctx)
	defer cancelHandler(nil) // always release the child context

	// Two channels, one for each direction:
	stopRenewal := make(chan struct{}) // we close it to say "please stop"
	renewalDone := make(chan struct{}) // heartbeat closes it to say "I have stopped"

	go func() {
		defer close(renewalDone)
		leaseErr = w.renewLease(ctx, stopRenewal, job)
		if leaseErr != nil {
			cancelHandler(leaseErr)
		}
	}()

	// Blocks until the handler returns. Cancellation is cooperative: a handler
	// that ignores its context keeps running even after the lease is lost.
	handleErr = handler.Handle(handlerCtx, job)

	// Stop the heartbeat and wait until it has really stopped. This way no
	// renewal can overlap with Complete or Fail, and it is safe to read
	// leaseErr, which the other goroutine writes.
	close(stopRenewal)
	<-renewalDone

	return handleErr, leaseErr
}

// Run keeps processing jobs until ctx is cancelled. It waits after empty queues
// and unexpected errors so it does not busy-loop or exit during a temporary
// store outage.
func (w *Worker) Run(ctx context.Context, pollInterval time.Duration) error {
	if pollInterval <= 0 {
		return ErrInvalidPollInterval
	}

	var wg sync.WaitGroup
	for range w.concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			w.runLoop(ctx, pollInterval)
		}()
	}

	wg.Wait()
	return nil
}

// renewLease is the heartbeat. It extends the lease at regular intervals until
// one of these happens:
//
//   - stop is closed (the handler finished): returns nil.
//   - ctx is cancelled (the worker is shutting down): returns nil.
//   - the lease is lost: returns the reason.
func (w *Worker) renewLease(ctx context.Context, stop <-chan struct{}, job Job) error {
	// Renew three times per lease, so one failed attempt is not fatal.
	interval := w.leaseDuration / 3
	if interval < time.Millisecond {
		interval = time.Millisecond // NewTicker panics on zero
	}
	// Our own estimate of when the lease runs out. The database holds the real
	// expiry; we need this for when the database cannot be reached.
	deadline := time.Now().Add(w.leaseDuration)

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		// Wait for whichever happens first.
		select {
		case <-stop:
			return nil
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}

		// Note the time before the call, so the estimate errs on the early side.
		sentAt := time.Now()
		err := w.store.RenewLease(ctx, job.ID, *job.ClaimToken, w.leaseDuration)
		switch {
		case err == nil:
			deadline = sentAt.Add(w.leaseDuration)

		case ctx.Err() != nil:
			return nil // the call failed because we are shutting down

		case errors.Is(err, ErrStaleClaim), errors.Is(err, ErrInvalidState), errors.Is(err, ErrNotFound):
			// The store answered: the job is no longer ours. Retrying is useless.
			return fmt.Errorf("lease for job %s was lost: %w", job.ID, err)

		default:
			// Probably temporary, such as a network blip. Report it and try
			// again on the next tick, unless the lease has run out meanwhile.
			w.reportError(fmt.Errorf("renew lease for job %s: %w", job.ID, err))
			if !time.Now().Before(deadline) {
				return fmt.Errorf("lease for job %s expired during renewal failures: %w", job.ID, err)
			}
		}
	}
}

func (w *Worker) runLoop(ctx context.Context, pollInterval time.Duration) {
	for {
		if ctx.Err() != nil {
			return
		}

		err := w.RunOnce(ctx)
		if err == nil {
			continue
		}
		if ctx.Err() != nil {
			return
		}

		if !errors.Is(err, ErrNoJobAvailable) {
			w.reportError(err)
		}
		if w.wait(ctx, pollInterval) {
			return
		}
	}
}

func (w *Worker) recordFailure(ctx context.Context, job Job, cause error) error {
	if job.ClaimToken == nil || *job.ClaimToken == "" {
		return fmt.Errorf("claimed job %s has no claim token", job.ID)
	}
	if err := w.store.Fail(ctx, job.ID, *job.ClaimToken, cause.Error()); err != nil {
		return fmt.Errorf("fail job %s after execution error: %w", job.ID, err)
	}
	return nil
}

func waitForNextPoll(ctx context.Context, interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return true
	case <-timer.C:
		return false
	}
}
