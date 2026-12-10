package dispatchr

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestWorkerRunOnceCompletesHandledJob(t *testing.T) {
	// Arrange a processing job and a handler that completes successfully.
	store := &fakeStore{claimedJob: Job{ID: "job-123", Type: "send_email", Status: StatusProcessing, ClaimToken: claimToken("token-1")}}
	registry := NewRegistry()
	if err := registry.Register("send_email", HandlerFunc(func(context.Context, Job) error { return nil })); err != nil {
		t.Fatalf("register handler: %v", err)
	}
	worker, err := NewWorker(store, registry, WithWorkerID("test-worker"))
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}

	// Act.
	err = worker.RunOnce(context.Background())

	// Assert the successful handler transitions the claimed job to completed.
	if err != nil || store.completedID != "job-123" || store.failedID != "" || store.claimedBy != "test-worker" {
		t.Fatalf("run error=%v completed=%q failed=%q, want completed job", err, store.completedID, store.failedID)
	}
}

func TestWorkerRunOnceRecordsHandlerFailure(t *testing.T) {
	// Arrange a handler that returns an application error.
	store := &fakeStore{claimedJob: Job{ID: "job-123", Type: "send_email", Status: StatusProcessing, ClaimToken: claimToken("token-2")}}
	registry := NewRegistry()
	_ = registry.Register("send_email", HandlerFunc(func(context.Context, Job) error { return errors.New("provider unavailable") }))
	worker, err := NewWorker(store, registry, WithWorkerID("test-worker"))
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}
	// Act.
	err = worker.RunOnce(context.Background())

	// Assert application failures are persisted without stopping the worker cycle.
	if err != nil || store.failedID != "job-123" || !strings.Contains(store.failureReason, "provider unavailable") {
		t.Fatalf("run error=%v failed=%q reason=%q, want persisted failure", err, store.failedID, store.failureReason)
	}
}

func TestWorkerRunRetriesUnexpectedError(t *testing.T) {
	// Arrange one temporary store error followed by an empty queue.
	claimCalls := 0
	store := &fakeStore{claimFunc: func(context.Context) (Job, error) {
		claimCalls++
		if claimCalls == 1 {
			return Job{}, errors.New("database unavailable")
		}
		return Job{}, ErrNoJobAvailable
	}}
	reported := 0
	worker, err := NewWorker(store, NewRegistry(), WithWorkerID("test-worker"), WithErrorReporter(func(error) { reported++ }))
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}

	waits := 0
	worker.wait = func(context.Context, time.Duration) bool {
		waits++
		return waits == 2
	}

	// Act.
	err = worker.Run(context.Background(), time.Second)

	// Assert the store error is reported and a second claim is attempted.
	if err != nil || claimCalls != 2 || reported != 1 {
		t.Fatalf("run error=%v claims=%d reports=%d, want one retry", err, claimCalls, reported)
	}
}

func TestNewWorkerValidatesDependencies(t *testing.T) {
	// Arrange valid dependencies for each negative constructor case.
	store := &fakeStore{}
	registry := NewRegistry()

	// Act and assert.
	if _, err := NewWorker(nil, registry); !errors.Is(err, ErrStoreRequired) {
		t.Fatalf("nil store error = %v, want ErrStoreRequired", err)
	}
	if _, err := NewWorker(store, nil); !errors.Is(err, ErrRegistryRequired) {
		t.Fatalf("nil registry error = %v, want ErrRegistryRequired", err)
	}
	if _, err := NewWorker(store, registry); !errors.Is(err, ErrWorkerIDRequired) {
		t.Fatalf("missing worker ID error = %v, want ErrWorkerIDRequired", err)
	}
	if _, err := NewWorker(store, registry, WithWorkerID("test-worker"), WithConcurrency(0)); !errors.Is(err, ErrInvalidConcurrency) {
		t.Fatalf("zero concurrency error = %v, want ErrInvalidConcurrency", err)
	}
	if _, err := NewWorker(store, registry, WithWorkerID("test-worker"), WithConcurrency(-1)); !errors.Is(err, ErrInvalidConcurrency) {
		t.Fatalf("negative concurrency error = %v, want ErrInvalidConcurrency", err)
	}
	if _, err := NewWorker(
		store,
		registry,
		WithWorkerID("test-worker"),
		WithLeaseDuration(0),
	); !errors.Is(err, ErrInvalidLeaseDuration) {
		t.Fatalf(
			"zero lease duration error = %v, want ErrInvalidLeaseDuration",
			err,
		)
	}

	if _, err := NewWorker(
		store,
		registry,
		WithWorkerID("test-worker"),
		WithLeaseDuration(-time.Second),
	); !errors.Is(err, ErrInvalidLeaseDuration) {
		t.Fatalf(
			"negative lease duration error = %v, want ErrInvalidLeaseDuration",
			err,
		)
	}
}

func TestWorkerRunRespectsConcurrencyLimit(t *testing.T) {
	// worker will allow no more than 2 handlers at once
	const concurrency = 2

	// list 3 jobs: the third helps prove it waits for a free slot
	store := &queueStore{
		jobs: []Job{
			{ID: "job-1", Type: "send_email", Status: StatusProcessing, ClaimToken: claimToken("token-3")},
			{ID: "job-2", Type: "send_email", Status: StatusProcessing, ClaimToken: claimToken("token-4")},
			{ID: "job-3", Type: "send_email", Status: StatusProcessing, ClaimToken: claimToken("token-5")},
		},
	}

	//
	started := make(chan struct{}, 3)
	release := make(chan struct{}, 3)

	var handlerMu sync.Mutex
	activeHandlers := 0
	maxActiveHandlers := 0

	registry := NewRegistry()
	if err := registry.Register("send_email", HandlerFunc(func(context.Context, Job) error {
		handlerMu.Lock()
		activeHandlers++

		if activeHandlers > maxActiveHandlers {
			maxActiveHandlers = activeHandlers
		}
		handlerMu.Unlock()

		started <- struct{}{}

		<-release

		handlerMu.Lock()
		activeHandlers--
		handlerMu.Unlock()

		return nil
	})); err != nil {
		t.Fatalf("register handler: %v", err)
	}

	// Build one worker process with two allowed execution slots.
	worker, err := NewWorker(
		store,
		registry,
		WithWorkerID("test-worker"),
		WithConcurrency(concurrency),
	)
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}

	// Cancellation tells all run loops to stop claiming new jobs.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Run blocks until all slots exit, so execute it in the background.
	done := make(chan error, 1)
	go func() {
		done <- worker.Run(ctx, time.Millisecond)
	}()

	// Both permitted slots must start handlers. If only one starts, concurrent
	// execution was not implemented correctly.
	for range concurrency {
		select {
		case <-started:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for handler to start")
		}
	}

	// A third job is available, but its handler must not start while both
	// configured slots remain blocked.
	select {
	case <-started:
		t.Fatal("started more handlers than the configured concurrency")
	case <-time.After(100 * time.Millisecond):
		// Correct: no third handler started.
	}

	// Confirm the highest observed simultaneous-handler count obeyed the limit.
	handlerMu.Lock()
	maxActive := maxActiveHandlers
	handlerMu.Unlock()

	if maxActive > concurrency {
		t.Fatalf("max active handlers = %d, want at most %d", maxActive, concurrency)
	}

	// Stop future claims, then allow the currently running handlers to finish.
	cancel()
	close(release)

	// Run must wait for all slots to exit and return normally after cancellation.
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run worker: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("worker did not stop after cancellation")
	}
}

// ---- Heartbeat tests ----
//
// The heartbeat is the lease renewal that runs while a handler works. These
// tests use fakeStore (at the bottom of this file) instead of a database, so
// each one can decide what RenewLease returns and then check what the worker did.

// testLease is short so tests are fast. The heartbeat ticks every testLease/3.
const testLease = 150 * time.Millisecond

// newHeartbeatWorker returns a worker whose store will hand it one job, "job-1",
// to be run by the given handler.
func newHeartbeatWorker(t *testing.T, store *fakeStore, handler HandlerFunc, options ...WorkerOption) *Worker {
	t.Helper()
	store.claimedJob = Job{ID: "job-1", Type: "work", Status: StatusProcessing, ClaimToken: claimToken("token-1")}

	registry := NewRegistry()
	if err := registry.Register("work", handler); err != nil {
		t.Fatalf("register handler: %v", err)
	}
	options = append([]WorkerOption{WithWorkerID("test-worker"), WithLeaseDuration(testLease)}, options...)
	worker, err := NewWorker(store, registry, options...)
	if err != nil {
		t.Fatalf("create worker: %v", err)
	}
	return worker
}

// waitForCancel is a handler that works until it is told to stop. The timeout
// only exists so that a broken heartbeat fails the test instead of hanging it.
func waitForCancel(ctx context.Context, _ Job) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(2 * time.Second):
		return errors.New("handler was never cancelled")
	}
}

// assertNothingRecorded checks that no outcome was written for the job. This is
// required after losing a lease: the job may belong to another worker.
func assertNothingRecorded(t *testing.T, store *fakeStore) {
	t.Helper()
	if store.completedID != "" || store.failedID != "" {
		t.Fatalf("completed=%q failed=%q, want no outcome recorded", store.completedID, store.failedID)
	}
}

// A job that runs longer than its lease is kept alive and still completes.
func TestHeartbeatRenewsLongJobThenCompletes(t *testing.T) {
	renewed := make(chan struct{}, 100)
	store := &fakeStore{renewFunc: func() error {
		renewed <- struct{}{}
		return nil
	}}
	// Rather than sleeping, the handler waits to see four renewals. Four ticks
	// of lease/3 is longer than one whole lease.
	worker := newHeartbeatWorker(t, store, func(context.Context, Job) error {
		for range 4 {
			select {
			case <-renewed:
			case <-time.After(2 * time.Second):
				return errors.New("no heartbeat")
			}
		}
		return nil
	})

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	if store.completedID != "job-1" || store.completedToken != "token-1" || store.failedID != "" {
		t.Fatalf("completed=%q token=%q failed=%q", store.completedID, store.completedToken, store.failedID)
	}
}

// The heartbeat goroutine must not outlive its job.
func TestHeartbeatStopsWhenHandlerReturns(t *testing.T) {
	store := &fakeStore{}
	worker := newHeartbeatWorker(t, store, func(context.Context, Job) error { return nil })

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}

	before := store.renewals.Load()
	time.Sleep(testLease) // enough time for about three more ticks
	if after := store.renewals.Load(); after != before {
		t.Fatalf("renewals went from %d to %d after the job finished", before, after)
	}
}

// Complete must wait for a renewal that is already in progress. This is why
// runWithHeartbeat waits on renewalDone.
func TestHeartbeatFinishesInFlightRenewalBeforeComplete(t *testing.T) {
	started := make(chan struct{}, 100)
	// finished is written by the heartbeat and read by Complete. It is safe only
	// if the worker really waits, so the race detector checks this too.
	finished := false
	store := &fakeStore{
		renewFunc: func() error {
			started <- struct{}{}
			time.Sleep(100 * time.Millisecond) // a slow database
			finished = true
			return nil
		},
	}
	store.completeFunc = func() error {
		if !finished {
			t.Error("Complete was called while a renewal was still running")
		}
		return nil
	}
	// Return while the renewal is in the middle of running.
	worker := newHeartbeatWorker(t, store, func(context.Context, Job) error {
		<-started
		return nil
	})

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
}

// When the store says the job is no longer ours, the handler is cancelled and
// nothing is written.
func TestHeartbeatLostLeaseCancelsHandler(t *testing.T) {
	for _, lost := range []error{ErrStaleClaim, ErrInvalidState, ErrNotFound} {
		t.Run(lost.Error(), func(t *testing.T) {
			store := &fakeStore{renewFunc: func() error { return lost }}
			var cause error
			worker := newHeartbeatWorker(t, store, func(ctx context.Context, job Job) error {
				err := waitForCancel(ctx, job)
				cause = context.Cause(ctx) // why were we cancelled?
				return err
			})

			err := worker.RunOnce(context.Background())

			if !errors.Is(err, lost) {
				t.Fatalf("run error = %v, want %v", err, lost)
			}
			if !errors.Is(cause, lost) {
				t.Fatalf("handler saw cause %v, want %v", cause, lost)
			}
			assertNothingRecorded(t, store)
		})
	}
}

// Cancellation is only a request. Even if the handler ignores it and reports
// success, a worker that lost its lease must not call Complete.
func TestHeartbeatLostLeaseBeatsHandlerSuccess(t *testing.T) {
	store := &fakeStore{renewFunc: func() error { return ErrStaleClaim }}
	worker := newHeartbeatWorker(t, store, func(ctx context.Context, _ Job) error {
		<-ctx.Done()
		return nil // claims success anyway
	})

	if err := worker.RunOnce(context.Background()); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("run error = %v, want ErrStaleClaim", err)
	}
	assertNothingRecorded(t, store)
}

// One failed renewal (a network blip) is reported but does not stop the job.
func TestHeartbeatSurvivesTemporaryError(t *testing.T) {
	blip := errors.New("connection reset")
	recovered := make(chan struct{}, 100)
	calls := 0 // only the heartbeat goroutine touches this
	store := &fakeStore{renewFunc: func() error {
		calls++
		if calls == 1 {
			return blip
		}
		recovered <- struct{}{}
		return nil
	}}

	var reported []error
	worker := newHeartbeatWorker(t, store,
		func(ctx context.Context, _ Job) error {
			select {
			case <-recovered:
				return ctx.Err() // nil unless we were wrongly cancelled
			case <-time.After(2 * time.Second):
				return errors.New("heartbeat did not try again")
			}
		},
		// A longer lease than usual, so a slow test machine cannot let it expire.
		WithLeaseDuration(600*time.Millisecond),
		WithErrorReporter(func(err error) { reported = append(reported, err) }),
	)

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	if store.completedID != "job-1" {
		t.Fatalf("completed = %q, want job-1", store.completedID)
	}
	if len(reported) != 1 || !errors.Is(reported[0], blip) {
		t.Fatalf("reported = %v, want the one temporary error", reported)
	}
}

// If renewal keeps failing for a whole lease, we must assume the job is lost.
func TestHeartbeatGivesUpWhenLeaseExpires(t *testing.T) {
	outage := errors.New("database unavailable")
	store := &fakeStore{renewFunc: func() error { return outage }}
	worker := newHeartbeatWorker(t, store, waitForCancel)

	if err := worker.RunOnce(context.Background()); !errors.Is(err, outage) {
		t.Fatalf("run error = %v, want the outage", err)
	}
	if got := store.renewals.Load(); got < 2 {
		t.Fatalf("renewal attempts = %d, want several before giving up", got)
	}
	assertNothingRecorded(t, store)
}

// Cancelling the worker reaches the handler and does not leave RunOnce stuck.
func TestHeartbeatStopsOnWorkerShutdown(t *testing.T) {
	ctx, shutdown := context.WithCancel(context.Background())
	defer shutdown()

	var handlerErr error
	worker := newHeartbeatWorker(t, &fakeStore{}, func(handlerCtx context.Context, job Job) error {
		shutdown()
		handlerErr = waitForCancel(handlerCtx, job)
		return handlerErr
	})

	// The return value is not checked: what should be saved for a job that was
	// interrupted by shutdown is decided later (BUILD-GUIDE Lesson 21).
	_ = worker.RunOnce(ctx)

	if !errors.Is(handlerErr, context.Canceled) {
		t.Fatalf("handler error = %v, want context.Canceled", handlerErr)
	}
}

// Without a claim token we cannot prove ownership, so the job must not run.
func TestRunOnceRejectsJobWithoutClaimToken(t *testing.T) {
	for name, token := range map[string]*string{"missing": nil, "empty": claimToken("")} {
		t.Run(name, func(t *testing.T) {
			store := &fakeStore{}
			ran := false
			worker := newHeartbeatWorker(t, store, func(context.Context, Job) error {
				ran = true
				return nil
			})
			store.claimedJob.ClaimToken = token

			if err := worker.RunOnce(context.Background()); err == nil {
				t.Fatal("run once succeeded, want an error")
			}
			if ran {
				t.Fatal("handler ran for a job with no claim token")
			}
			assertNothingRecorded(t, store)
		})
	}
}

// A job type nobody registered is recorded as a failure, using the claim token.
func TestRunOnceFailsUnknownJobType(t *testing.T) {
	store := &fakeStore{}
	worker := newHeartbeatWorker(t, store, func(context.Context, Job) error { return nil })
	store.claimedJob.Type = "unknown"

	if err := worker.RunOnce(context.Background()); err != nil {
		t.Fatalf("run once: %v", err)
	}
	if store.failedID != "job-1" || store.failedToken != "token-1" {
		t.Fatalf("failed=%q token=%q, want job-1 failed with token-1", store.failedID, store.failedToken)
	}
}

// If saving the result is rejected, the caller must hear about it.
func TestRunOnceReturnsCompleteError(t *testing.T) {
	store := &fakeStore{completeFunc: func() error { return ErrStaleClaim }}
	worker := newHeartbeatWorker(t, store, func(context.Context, Job) error { return nil })

	if err := worker.RunOnce(context.Background()); !errors.Is(err, ErrStaleClaim) {
		t.Fatalf("run error = %v, want ErrStaleClaim", err)
	}
}

// ---- Fake stores ----

type fakeStore struct {
	claimedJob     Job
	claimErr       error
	claimFunc      func(context.Context) (Job, error)
	claimedBy      string
	completedID    string
	failedID       string
	failureReason  string
	completedToken string
	failedToken    string

	// Optional hooks, so a test can decide how the store behaves.
	renewFunc    func() error
	completeFunc func() error
	// renewals is atomic because the heartbeat goroutine writes it.
	renewals atomic.Int32
}

type queueStore struct {
	mu   sync.Mutex
	jobs []Job
}

func (*fakeStore) Create(context.Context, Job) error { return nil }
func (*fakeStore) Get(context.Context, string) (Job, error) {
	return Job{}, ErrNotFound
}
func (s *fakeStore) ClaimNext(ctx context.Context, workerID string, _ time.Duration) (Job, error) {
	s.claimedBy = workerID

	if s.claimFunc != nil {
		return s.claimFunc(ctx)
	}
	return s.claimedJob, s.claimErr
}
func (s *fakeStore) Complete(_ context.Context, id, claimToken string) error {
	s.completedID = id
	s.completedToken = claimToken
	if s.completeFunc != nil {
		return s.completeFunc()
	}
	return nil
}

// RenewLease counts heartbeats and lets a test choose the result.
func (s *fakeStore) RenewLease(context.Context, string, string, time.Duration) error {
	s.renewals.Add(1)
	if s.renewFunc != nil {
		return s.renewFunc()
	}
	return nil
}
func (s *fakeStore) Fail(_ context.Context, id, claimToken, reason string) error {
	s.failedID = id
	s.failedToken = claimToken
	s.failureReason = reason
	return nil
}

var _ Store = (*fakeStore)(nil)

// Create is unused by this test.
func (*queueStore) Create(context.Context, Job) error {
	return nil
}

// Get is unused by this test.
func (*queueStore) Get(context.Context, string) (Job, error) {
	return Job{}, ErrNotFound
}

// ClaimNext gives each caller one distinct queued job.
func (s *queueStore) ClaimNext(context.Context, string, time.Duration) (Job, error) {
	// Lock before inspecting/removing a job so two slots cannot receive the
	// same item from this in-memory test queue.
	s.mu.Lock()
	defer s.mu.Unlock()

	// Match Dispatchr's real empty-queue behavior once all test jobs are used.
	if len(s.jobs) == 0 {
		return Job{}, ErrNoJobAvailable
	}

	// Remove and return the oldest remaining test job.
	job := s.jobs[0]
	s.jobs = s.jobs[1:]
	return job, nil
}

// Complete is intentionally a no-op: this test measures handler concurrency.
func (*queueStore) Complete(context.Context, string, string) error {
	return nil
}

// Fail is intentionally a no-op: the test handler always succeeds.
func (*queueStore) Fail(context.Context, string, string, string) error {
	return nil
}

// RenewLease is a no-op: this test is not about leases.
func (*queueStore) RenewLease(context.Context, string, string, time.Duration) error {
	return nil
}

// Compile-time check that queueStore implements the public Store contract.
var _ Store = (*queueStore)(nil)

// claimToken returns a pointer to token for claimed-job test fixtures.
func claimToken(token string) *string { return &token }
