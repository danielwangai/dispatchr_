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
	// ErrInvalidLeaseDuration indicates that a worker has set a lease value <= 1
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

// RunOnce claims and processes one job. Handler failures are persisted as failed
// jobs; only claim and state-transition failures are returned to the caller.
func (w *Worker) RunOnce(ctx context.Context) error {
	job, err := w.store.ClaimNext(ctx, w.id, w.leaseDuration)
	if err != nil {
		return fmt.Errorf("claim next job: %w", err)
	}

	if job.ClaimToken == nil || *job.ClaimToken == "" {
		return fmt.Errorf("claimed job %s has no claim token", job.ID)
	}
	handler, err := w.registry.HandlerFor(job.Type)
	if err != nil {
		return w.recordFailure(ctx, job, fmt.Errorf("find handler for job type %q: %w", job.Type, err))
	}

	if err := handler.Handle(ctx, job); err != nil {
		return w.recordFailure(ctx, job, fmt.Errorf("run handler for job type %q: %w", job.Type, err))
	}

	if err := w.store.Complete(ctx, job.ID, *job.ClaimToken); err != nil {
		return fmt.Errorf("complete job %s: %w", job.ID, err)
	}
	return nil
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
