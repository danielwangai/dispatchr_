package dispatchr

import (
	"context"
	"errors"
	"strings"
	"sync"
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

		if activeHandlers < maxActiveHandlers {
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

// Compile-time check that queueStore implements the public Store contract.
var _ Store = (*queueStore)(nil)

// claimToken returns a pointer to token for claimed-job test fixtures.
func claimToken(token string) *string { return &token }
