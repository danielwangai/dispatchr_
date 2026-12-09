//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/danielwangai/dispatchr"
	"github.com/danielwangai/dispatchr/postgres"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func TestStoreCreateAndGet(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)

	// Arrange.
	createdAt := time.Now().UTC().Truncate(time.Microsecond)
	job := dispatchr.Job{
		ID:          "00000000-0000-0000-0000-000000000001",
		Type:        "send_email",
		Payload:     json.RawMessage(`{"to":"customer@example.com"}`),
		Status:      dispatchr.StatusPending,
		Attempts:    0,
		MaxAttempts: 3,
		CreatedAt:   createdAt,
		UpdatedAt:   createdAt,
	}

	store := postgres.NewStore(pool)
	// Act.
	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	got, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	// Assert.
	if got.ID != job.ID || got.Type != job.Type || got.Status != job.Status || got.Attempts != job.Attempts || got.MaxAttempts != job.MaxAttempts {
		t.Fatalf("got job metadata %#v, want %#v", got, job)
	}
	assertJSONEqual(t, got.Payload, job.Payload)

	if got.LockedBy != nil || got.LeaseExpiresAt != nil || got.ClaimToken != nil {
		t.Fatalf("pending job ownership metadata locked_by=%v lease_expires_at=%v claim_token=%v, want nil", got.LockedBy, got.LeaseExpiresAt, got.ClaimToken)
	}

	if got.LastError != nil || got.CompletedAt != nil {
		t.Fatalf("got nullable fields last_error=%v completed_at=%v, want nil", got.LastError, got.CompletedAt)
	}
	if !got.CreatedAt.Equal(job.CreatedAt) || !got.UpdatedAt.Equal(job.UpdatedAt) {
		t.Fatalf("got timestamps created_at=%s updated_at=%s, want %s", got.CreatedAt, got.UpdatedAt, job.CreatedAt)
	}
}

// TestStoreCreateAndGetLeaseMetadata verifies storage only. It simulates the
// processing state that ClaimNext will create in Phase 3; this test does not
// claim, renew, expire, or recover a job.
func TestStoreCreateAndGetLeaseMetadata(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)

	createdAt := time.Now().UTC().Truncate(time.Microsecond)
	leaseExpiresAt := createdAt.Add(30 * time.Second)
	lockedBy := "worker-a"
	claimToken := "00000000-0000-0000-0000-000000000099"

	job := processingJob("00000000-0000-0000-0000-000000000012", createdAt)
	job.LockedBy = &lockedBy
	job.LeaseExpiresAt = &leaseExpiresAt
	job.ClaimToken = &claimToken

	store := postgres.NewStore(pool)
	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create job with lease metadata: %v", err)
	}

	got, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get job with lease metadata: %v", err)
	}

	if got.LockedBy == nil || *got.LockedBy != lockedBy {
		t.Fatalf("locked_by = %v, want %q", got.LockedBy, lockedBy)
	}
	if got.LeaseExpiresAt == nil || !got.LeaseExpiresAt.Equal(leaseExpiresAt) {
		t.Fatalf(
			"lease_expires_at = %v, want %s",
			got.LeaseExpiresAt,
			leaseExpiresAt,
		)
	}

	if got.ClaimToken == nil || *got.ClaimToken != claimToken {
		t.Fatalf("claim_token = %v, want %q", got.ClaimToken, claimToken)
	}
}

func TestStoreGetNonExistentJob(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)

	// Act.
	_, err := postgres.NewStore(pool).Get(context.Background(), "00000000-0000-0000-0000-000000000002")

	// Assert.
	if !errors.Is(err, dispatchr.ErrNotFound) {
		t.Fatalf("get missing job error = %v, want dispatchr.ErrNotFound", err)
	}
}

func TestStoreCreateAndGetFailedJob(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)

	// Arrange.
	lastError := "email provider returned 503"
	completedAt := time.Now().UTC().Truncate(time.Microsecond)
	job := dispatchr.Job{
		ID:          "00000000-0000-0000-0000-000000000003",
		Type:        "send_email",
		Payload:     json.RawMessage(`{"to":"customer@example.com"}`),
		Status:      dispatchr.StatusFailed,
		Attempts:    3,
		MaxAttempts: 3,
		LastError:   &lastError,
		CompletedAt: &completedAt,
		CreatedAt:   completedAt,
		UpdatedAt:   completedAt,
	}

	store := postgres.NewStore(pool)
	// Act.
	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create failed job: %v", err)
	}

	got, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get failed job: %v", err)
	}

	// Assert.
	if got.LastError == nil || *got.LastError != lastError {
		t.Fatalf("got last_error %v, want %q", got.LastError, lastError)
	}
	if got.CompletedAt == nil || !got.CompletedAt.Equal(completedAt) {
		t.Fatalf("got completed_at %v, want %s", got.CompletedAt, completedAt)
	}
}

func TestStoreCreateRejectsDuplicateID(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)

	// Arrange.
	createdAt := time.Now().UTC().Truncate(time.Microsecond)
	job := dispatchr.Job{
		ID:          "00000000-0000-0000-0000-000000000004",
		Type:        "send_email",
		Payload:     json.RawMessage(`{"to":"customer@example.com"}`),
		Status:      dispatchr.StatusPending,
		MaxAttempts: 3,
		CreatedAt:   createdAt,
		UpdatedAt:   createdAt,
	}
	store := postgres.NewStore(pool)
	// create job(first time)
	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create first job: %v", err)
	}

	// Act.
	// create job as duplicate(run store.Create twice with the same job)
	err := store.Create(context.Background(), job)

	// Assert.
	var databaseError *pgconn.PgError
	if !errors.As(err, &databaseError) || databaseError.Code != "23505" {
		t.Fatalf("duplicate create error = %v, want PostgreSQL unique violation", err)
	}
}

func TestStoreCreateRejectsZeroMaxAttempts(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)

	// Arrange.
	createdAt := time.Now().UTC().Truncate(time.Microsecond)
	job := dispatchr.Job{
		ID:          "00000000-0000-0000-0000-000000000005",
		Type:        "send_email",
		Payload:     json.RawMessage(`{"to":"customer@example.com"}`),
		Status:      dispatchr.StatusPending,
		MaxAttempts: 0,
		CreatedAt:   createdAt,
		UpdatedAt:   createdAt,
	}

	// Act.
	err := postgres.NewStore(pool).Create(context.Background(), job)

	// Assert.
	var databaseError *pgconn.PgError
	if !errors.As(err, &databaseError) || databaseError.Code != "23514" {
		t.Fatalf("create error = %v, want PostgreSQL check violation", err)
	}
}

// TestStoreClaimNextClaimsOldestPendingJob verifies FIFO claiming and state updates.
func TestStoreClaimNextClaimsOldestPendingJob(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)

	// Arrange two pending jobs with different submission times.
	store := postgres.NewStore(pool)
	now := time.Now().UTC().Truncate(time.Microsecond)
	oldest := pendingJob("00000000-0000-0000-0000-000000000006", now.Add(-time.Minute))
	newer := pendingJob("00000000-0000-0000-0000-000000000007", now)
	for _, job := range []dispatchr.Job{oldest, newer} {
		if err := store.Create(context.Background(), job); err != nil {
			t.Fatalf("create job: %v", err)
		}
	}

	// Act: claim one job.
	claimed, err := store.ClaimNext(context.Background(), "worker-a", 30*time.Second)

	// Assert: the older job is processing and has one attempt.
	if err != nil {
		t.Fatalf("claim next job: %v", err)
	}
	if claimed.ID != oldest.ID || claimed.Status != dispatchr.StatusProcessing || claimed.Attempts != 1 {
		t.Fatalf("claimed job %#v, want oldest job processing with one attempt", claimed)
	}

	if claimed.LockedBy == nil || *claimed.LockedBy != "worker-a" {
		t.Fatalf("locked by = %v, want worker-a", claimed.LockedBy)
	}

	if claimed.LeaseExpiresAt == nil || !claimed.LeaseExpiresAt.After(now) {
		t.Fatalf("lease_expires_at = %v, want a future time", claimed.LeaseExpiresAt)
	}

	if claimed.ClaimToken == nil || *claimed.ClaimToken == "" {
		t.Fatal("claim_token is nil or empty, want a fresh claim token")
	}

	persisted, err := store.Get(context.Background(), claimed.ID)
	if err != nil {
		t.Fatalf("get claimed job: %v", err)
	}

	if persisted.ClaimToken == nil || *persisted.ClaimToken != *claimed.ClaimToken {
		t.Fatalf("persisted claim_token = %v, want %q", persisted.ClaimToken, *claimed.ClaimToken)
	}

	if persisted.LeaseExpiresAt == nil ||
		!persisted.LeaseExpiresAt.Equal(*claimed.LeaseExpiresAt) {
		t.Fatalf(
			"persisted lease_expires_at = %v, want %s",
			persisted.LeaseExpiresAt,
			*claimed.LeaseExpiresAt,
		)
	}
}

// TestStoreClaimNextReturnsNoJobAvailable verifies empty queues return the expected error.
func TestStoreClaimNextReturnsNoJobAvailable(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)

	// Act: claim from an empty queue.
	_, err := postgres.NewStore(pool).ClaimNext(context.Background(), "worker-a", 30*time.Second)

	// Assert: no work is available.
	if !errors.Is(err, dispatchr.ErrNoJobAvailable) {
		t.Fatalf("claim next error = %v, want dispatchr.ErrNoJobAvailable", err)
	}
}

// TestStoreClaimNextDoesNotDoubleClaimJob verifies competing claimers cannot share a job.
// It is like two staff members reaching for one ticket: only one may take it.
// A start gate releases both claimers together, and several rounds increase race coverage.
func TestStoreClaimNextDoesNotDoubleClaimJob(t *testing.T) {
	pool := testPool(t)
	store := postgres.NewStore(pool)

	// Repeat the race because goroutine scheduling is nondeterministic.
	for range 20 {
		// Start every round with one pending job.
		clearJobs(t, pool)
		job := pendingJob("00000000-0000-0000-0000-000000000008", time.Now().UTC().Truncate(time.Microsecond))
		if err := store.Create(context.Background(), job); err != nil {
			t.Fatalf("create job: %v", err)
		}

		// Prepare two claimers and hold both behind the start gate.
		type claimResult struct {
			job dispatchr.Job
			err error
		}
		start := make(chan struct{})
		ready := make(chan struct{}, 2)
		results := make(chan claimResult, 2)
		var waitGroup sync.WaitGroup
		for workerNumber := range 2 {
			workerID := fmt.Sprintf("worker-%d", workerNumber+1)

			waitGroup.Add(1)
			go func(workerID string) {
				defer waitGroup.Done()
				ready <- struct{}{}
				<-start
				claimed, err := store.ClaimNext(context.Background(), workerID, 30*time.Second)
				results <- claimResult{job: claimed, err: err}
			}(workerID)
		}

		// Wait until both claimers are ready, then release them together.
		for range 2 {
			<-ready
		}
		close(start)
		waitGroup.Wait()
		close(results)

		// Assert that one claimer receives the job and the other receives no work.
		claimedCount := 0
		for result := range results {
			if result.err == nil {
				if result.job.ID != job.ID {
					t.Fatalf("claimed job ID = %s, want %s", result.job.ID, job.ID)
				}
				claimedCount++
				continue
			}
			if !errors.Is(result.err, dispatchr.ErrNoJobAvailable) {
				t.Fatalf("claim next error = %v, want dispatchr.ErrNoJobAvailable", result.err)
			}
		}
		if claimedCount != 1 {
			t.Fatalf("claimed count = %d, want 1", claimedCount)
		}
	}
}

// TestConcurrentWorkersProcessEveryJobOnce exercises the complete claim and
// execution path under sustained contention. Each worker has its own Worker
// instance and competes for jobs through PostgreSQL, just as independently
// deployed worker processes would.
func TestConcurrentWorkersProcessEveryJobOnce(t *testing.T) {
	const (
		jobCount    = 1_000
		workerCount = 20
	)

	pool := testPool(t)
	clearJobs(t, pool)
	store := postgres.NewStore(pool)

	createdAt := time.Now().UTC().Truncate(time.Microsecond)
	jobIDs := make([]string, 0, jobCount)
	for jobNumber := range jobCount {
		jobID := fmt.Sprintf("00000000-0000-0000-0000-%012d", jobNumber+1)
		jobIDs = append(jobIDs, jobID)
		if err := store.Create(context.Background(), pendingJob(jobID, createdAt)); err != nil {
			t.Fatalf("create job %s: %v", jobID, err)
		}
	}

	var (
		handledMu sync.Mutex
		handled   = make(map[string]int, jobCount)
	)
	registry := dispatchr.NewRegistry()
	if err := registry.Register("send_email", dispatchr.HandlerFunc(func(_ context.Context, job dispatchr.Job) error {
		handledMu.Lock()
		handled[job.ID]++
		handledMu.Unlock()
		return nil
	})); err != nil {
		t.Fatalf("register handler: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	start := make(chan struct{})
	errs := make(chan error, workerCount)
	var workers sync.WaitGroup
	for workerNumber := range workerCount {
		worker, err := dispatchr.NewWorker(
			store,
			registry,
			dispatchr.WithWorkerID(fmt.Sprintf("contention-worker-%d", workerNumber+1)),
		)
		if err != nil {
			t.Fatalf("create worker %d: %v", workerNumber+1, err)
		}

		workers.Add(1)
		go func(worker *dispatchr.Worker) {
			defer workers.Done()
			<-start
			for {
				err := worker.RunOnce(ctx)
				switch {
				case err == nil:
					continue
				case errors.Is(err, dispatchr.ErrNoJobAvailable):
					return
				default:
					errs <- err
					return
				}
			}
		}(worker)
	}
	close(start)
	workers.Wait()
	close(errs)

	for err := range errs {
		t.Errorf("worker processing error: %v", err)
	}
	if t.Failed() {
		return
	}

	handledMu.Lock()
	defer handledMu.Unlock()
	if len(handled) != jobCount {
		t.Fatalf("handled %d distinct jobs, want %d", len(handled), jobCount)
	}
	for _, jobID := range jobIDs {
		if handled[jobID] != 1 {
			t.Errorf("job %s handled %d times, want 1", jobID, handled[jobID])
		}
	}

	var completed, attemptedOnce, nonCompleted int
	if err := pool.QueryRow(context.Background(), `
		SELECT
			COUNT(*) FILTER (WHERE status = $1),
			COUNT(*) FILTER (WHERE attempts = 1),
			COUNT(*) FILTER (WHERE status <> $1)
		FROM jobs`, dispatchr.StatusCompleted).Scan(&completed, &attemptedOnce, &nonCompleted); err != nil {
		t.Fatalf("summarize processed jobs: %v", err)
	}
	if completed != jobCount || attemptedOnce != jobCount || nonCompleted != 0 {
		t.Fatalf("completed=%d attempts_once=%d non_completed=%d, want all %d jobs completed after one attempt", completed, attemptedOnce, nonCompleted, jobCount)
	}
}

// TestStoreComplete marks a processing job as completed.
func TestStoreComplete(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)
	store := postgres.NewStore(pool)

	// Arrange a job already claimed by a worker.
	claimToken := "00000000-0000-0000-0000-0000000000a1"
	job := processingJob("00000000-0000-0000-0000-000000000009", time.Now().UTC().Truncate(time.Microsecond))
	job.ClaimToken = &claimToken
	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	// Act: record successful execution.
	if err := store.Complete(context.Background(), job.ID, claimToken); err != nil {
		t.Fatalf("complete job: %v", err)
	}

	// Assert: the job is completed and has a completion time.
	got, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got.Status != dispatchr.StatusCompleted || got.CompletedAt == nil || got.LastError != nil {
		t.Fatalf("completed job %#v, want completed status, completion time, and no error", got)
	}
}

// TestStoreFail marks a processing job as failed and preserves its error.
func TestStoreFail(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)
	store := postgres.NewStore(pool)

	// Arrange a job already claimed by a worker.
	claimToken := "00000000-0000-0000-0000-0000000000a2"
	job := processingJob("00000000-0000-0000-0000-000000000010", time.Now().UTC().Truncate(time.Microsecond))
	job.ClaimToken = &claimToken
	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	// Act: record a handler failure.
	const reason = "email provider returned 503"
	if err := store.Fail(context.Background(), job.ID, claimToken, reason); err != nil {
		t.Fatalf("fail job: %v", err)
	}

	// Assert: the job is failed with its failure details.
	got, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got.Status != dispatchr.StatusFailed || got.CompletedAt == nil || got.LastError == nil || *got.LastError != reason {
		t.Fatalf("failed job %#v, want failed status, completion time, and error %q", got, reason)
	}
}

// TestStoreCompletionTransitionsRejectPendingJobs verifies workers cannot finish unclaimed dispatchr.
func TestStoreCompletionTransitionsRejectPendingJobs(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)
	store := postgres.NewStore(pool)

	// Arrange a job that no worker has claimed.
	job := pendingJob("00000000-0000-0000-0000-000000000011", time.Now().UTC().Truncate(time.Microsecond))
	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	// Act: attempt both terminal transitions without first claiming the job.
	const claimToken = "00000000-0000-0000-0000-0000000000f1"
	completionErr := store.Complete(context.Background(), job.ID, claimToken)
	failErr := store.Fail(context.Background(), job.ID, claimToken, "should not be saved")

	// Assert: both transitions are rejected and the job remains pending.
	if !errors.Is(completionErr, dispatchr.ErrInvalidState) {
		t.Fatalf("complete error = %v, want dispatchr.ErrInvalidState", completionErr)
	}
	if !errors.Is(failErr, dispatchr.ErrInvalidState) {
		t.Fatalf("fail error = %v, want dispatchr.ErrInvalidState", failErr)
	}
	got, err := store.Get(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if got.Status != dispatchr.StatusPending || got.LastError != nil || got.CompletedAt != nil {
		t.Fatalf("pending job %#v was unexpectedly changed", got)
	}
}

func TestStoreClaimNextReclaimsExpiredLease(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)
	store := postgres.NewStore(pool)

	now := time.Now().UTC().Truncate(time.Microsecond)
	expiredAt := now.Add(-time.Minute)
	oldWorkerId := "crashed-worker"
	oldClaimToken := "00000000-0000-0000-0000-000000000021"

	job := processingJob("00000000-0000-0000-0000-000000000021", now.Add(-2*time.Minute))
	job.LockedBy = &oldWorkerId
	job.LeaseExpiresAt = &expiredAt
	job.ClaimToken = &oldClaimToken

	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	recoveryWorkerID := "recovery-worker"
	claimed, err := store.ClaimNext(context.Background(), recoveryWorkerID, 30*time.Second)
	if err != nil {
		t.Fatalf("reclaim expired job: %v", err)
	}

	if claimed.ID != job.ID {
		t.Fatalf("got(claimed job id)=%q, want %q", claimed.ID, job.ID)
	}
	if claimed.LockedBy == nil || *claimed.LockedBy != recoveryWorkerID {
		t.Fatalf("got(locked by)=%v, want %v", claimed.LockedBy, recoveryWorkerID)
	}
	if claimed.Attempts != 2 {
		t.Fatalf("got(attempts)=%d, want 2", claimed.Attempts)
	}
	if claimed.LeaseExpiresAt == nil || !claimed.LeaseExpiresAt.After(now) {
		t.Fatalf("lease_expires_at = %v, want a future time", claimed.LeaseExpiresAt)
	}
	if claimed.ClaimToken == nil || *claimed.ClaimToken == oldClaimToken {
		t.Fatalf(
			"claim_token = %v, want a new token different from %q",
			claimed.ClaimToken,
			oldClaimToken,
		)
	}
}

func TestStoreClaimNextDoesNotClaimJobWithActiveLease(t *testing.T) {
	pool := testPool(t)
	clearJobs(t, pool)
	store := postgres.NewStore(pool)

	now := time.Now().UTC().Truncate(time.Microsecond)
	expiredAt := now.Add(30 * time.Second)
	workerID := "active-worker"
	claimToken := "00000000-0000-0000-0000-0000000000ba"

	job := processingJob("00000000-0000-0000-0000-0000000000ba", now)
	job.LockedBy = &workerID
	job.ClaimToken = &claimToken
	job.LeaseExpiresAt = &expiredAt

	if err := store.Create(context.Background(), job); err != nil {
		t.Fatalf("create job: %v", err)
	}

	secondWorkerID := "second-worker"
	_, err := store.ClaimNext(context.Background(), secondWorkerID, 30*time.Second)

	// No job should be available to run
	if !errors.Is(err, dispatchr.ErrNoJobAvailable) {
		t.Fatalf(
			"claim next error = %v, want dispatchr.ErrNoJobAvailable",
			err,
		)
	}
}

func testPool(t *testing.T) *pgxpool.Pool {
	t.Helper()

	databaseURL := os.Getenv("DISPATCHR_TEST_DATABASE_URL")
	if databaseURL == "" {
		t.Fatal("DISPATCHR_TEST_DATABASE_URL must be set; run make integration-test")
	}

	pool, err := pgxpool.New(context.Background(), databaseURL)
	if err != nil {
		t.Fatalf("connect to test database: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func clearJobs(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), "TRUNCATE jobs"); err != nil {
		t.Fatalf("clear jobs: %v", err)
	}
}

func pendingJob(id string, createdAt time.Time) dispatchr.Job {
	return dispatchr.Job{
		ID:          id,
		Type:        "send_email",
		Payload:     json.RawMessage(`{"to":"customer@example.com"}`),
		Status:      dispatchr.StatusPending,
		MaxAttempts: 3,
		CreatedAt:   createdAt,
		UpdatedAt:   createdAt,
	}
}

func processingJob(id string, createdAt time.Time) dispatchr.Job {
	job := pendingJob(id, createdAt)
	job.Status = dispatchr.StatusProcessing
	job.Attempts = 1
	return job
}

func assertJSONEqual(t *testing.T, got, want json.RawMessage) {
	t.Helper()

	var gotValue, wantValue any
	if err := json.Unmarshal(got, &gotValue); err != nil {
		t.Fatalf("unmarshal returned payload: %v", err)
	}
	if err := json.Unmarshal(want, &wantValue); err != nil {
		t.Fatalf("unmarshal expected payload: %v", err)
	}
	if !reflect.DeepEqual(gotValue, wantValue) {
		t.Fatalf("got payload %s, want %s", got, want)
	}
}
