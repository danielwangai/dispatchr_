package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/danielwangai/dispatchr"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const jobColumns = `id, type, payload, status, locked_by, lease_expires_at, claim_token, attempts, max_attempts, last_error, completed_at, created_at, updated_at`

// Store persists jobs in PostgreSQL.
type Store struct {
	pool *pgxpool.Pool
}

var _ dispatchr.Store = (*Store)(nil)

// NewStore creates a Dispatchr store backed by a PostgreSQL pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Create persists a new job with its current lifecycle state and metadata.
func (s *Store) Create(ctx context.Context, job dispatchr.Job) error {
	const query = `
		INSERT INTO jobs (` + jobColumns + `)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`

	_, err := s.pool.Exec(ctx, query, job.ID, job.Type, job.Payload, job.Status, job.LockedBy, job.LeaseExpiresAt, job.ClaimToken,
		job.Attempts, job.MaxAttempts, job.LastError, job.CompletedAt, job.CreatedAt, job.UpdatedAt)
	if err != nil {
		return fmt.Errorf("create job: %w", err)
	}
	return nil
}

// Get retrieves a job by ID. It returns dispatchr.ErrNotFound when absent.
func (s *Store) Get(ctx context.Context, id string) (dispatchr.Job, error) {
	const query = `SELECT ` + jobColumns + ` FROM jobs WHERE id = $1`

	job, err := scanJob(s.pool.QueryRow(ctx, query, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return dispatchr.Job{}, fmt.Errorf("%w: %s", dispatchr.ErrNotFound, id)
	}
	if err != nil {
		return dispatchr.Job{}, fmt.Errorf("get job: %w", err)
	}
	return job, nil
}

// ClaimNext atomically assigns an eligible job to a worker.
//
// A job is eligible when it is pending or when its current processing lease
// has expired. Every successful claim receives a new owner, lease expiry, and
// claim token.
func (s *Store) ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (dispatchr.Job, error) {
	if leaseDuration <= 0 {
		return dispatchr.Job{}, dispatchr.ErrInvalidLeaseDuration
	}

	claimToken := uuid.NewString()
	leaseMicroseconds := leaseDuration.Microseconds()

	const query = `
		WITH next_job AS (
			SELECT id
			FROM jobs
			WHERE (
				status = $1 OR (status = $2 AND lease_expires_at <= NOW())
			)
			AND attempts < max_attempts
			ORDER BY created_at, id
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		)
		UPDATE jobs
		SET status = $2,
			attempts = jobs.attempts + 1,
			locked_by = $3,
			lease_expires_at = NOW() + (
				$4::bigint * INTERVAL '1 microsecond'
			),
			claim_token = $5,
			updated_at = NOW()
		FROM next_job
		WHERE jobs.id = next_job.id
		RETURNING jobs.id, jobs.type, jobs.payload, jobs.status,
                        jobs.locked_by, jobs.lease_expires_at, jobs.claim_token,
                        jobs.attempts, jobs.max_attempts, jobs.last_error,
                        jobs.completed_at, jobs.created_at, jobs.updated_at`

	job, err := scanJob(s.pool.QueryRow(ctx, query, dispatchr.StatusPending, dispatchr.StatusProcessing, workerID, leaseMicroseconds, claimToken))
	if errors.Is(err, pgx.ErrNoRows) {
		return dispatchr.Job{}, dispatchr.ErrNoJobAvailable
	}
	if err != nil {
		return dispatchr.Job{}, fmt.Errorf("claim next job: %w", err)
	}
	return job, nil
}

// Complete marks a processing job as completed and records its completion time.
func (s *Store) Complete(ctx context.Context, id, claimToken string) error {
	const query = `
		UPDATE jobs
		SET status = $2, last_error = NULL, completed_at = NOW(), locked_by = NULL, lease_expires_at = NULL, claim_token=NULL, updated_at = NOW()
		WHERE id = $1 AND status = $3 AND claim_token = $4`

	tag, err := s.pool.Exec(ctx, query, id, dispatchr.StatusCompleted, dispatchr.StatusProcessing, claimToken)
	if err != nil {
		return fmt.Errorf("complete job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.classifyProcessingError(ctx, id, claimToken)
	}
	return nil
}

// Fail marks a processing job as failed and records the failure reason.
func (s *Store) Fail(ctx context.Context, id, claimToken, reason string) error {
	const query = `
		UPDATE jobs
		SET status = $2, last_error = $3, completed_at = NOW(), locked_by = NULL, lease_expires_at = NULL, claim_token = NULL, updated_at = NOW()
		WHERE id = $1 AND status = $4 AND claim_token = $5`

	tag, err := s.pool.Exec(ctx, query, id, dispatchr.StatusFailed, reason, dispatchr.StatusProcessing, claimToken)
	if err != nil {
		return fmt.Errorf("fail job: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return s.classifyProcessingError(ctx, id, claimToken)
	}
	return nil
}

// RenewLease extends the lease of a processing job owned by claimToken.
// It uses the PostgreSQL clock so lease expiry stays consistent with ClaimNext.
func (s *Store) RenewLease(ctx context.Context, id, claimToken string, leaseDuration time.Duration) error {
	if leaseDuration <= 0 {
		return dispatchr.ErrInvalidLeaseDuration
	}

	const query = `
		UPDATE jobs
		SET lease_expires_at = NOW() + ($4::bigint * INTERVAL '1 microsecond'),
			updated_at = NOW()
		WHERE id = $1 AND status = $2 AND claim_token = $3`

	tag, err := s.pool.Exec(ctx, query, id, dispatchr.StatusProcessing, claimToken, leaseDuration.Microseconds())
	if err != nil {
		return fmt.Errorf("renew lease for job id: %s: %w", id, err)
	}

	if tag.RowsAffected() == 0 {
		return s.classifyProcessingError(ctx, id, claimToken)
	}

	return nil
}

func (s *Store) classifyProcessingError(ctx context.Context, id, claimToken string) error {
	var (
		status       dispatchr.Status
		currentToken *string
	)
	err := s.pool.QueryRow(ctx, "SELECT status, claim_token FROM jobs WHERE id = $1", id).Scan(&status, &currentToken)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: %s", dispatchr.ErrNotFound, id)
	}
	if err != nil {
		return fmt.Errorf("get job claim state: %w", err)
	}
	if status != dispatchr.StatusProcessing {
		return fmt.Errorf(
			"%w: job %s is %s",
			dispatchr.ErrInvalidState,
			id,
			status,
		)
	}
	if currentToken == nil || *currentToken != claimToken {
		return fmt.Errorf("%w: job %s", dispatchr.ErrStaleClaim, id)
	}
	return fmt.Errorf("%w: job %s is %s", dispatchr.ErrInvalidState, id, status)
}

func scanJob(row pgx.Row) (dispatchr.Job, error) {
	var (
		job     dispatchr.Job
		payload []byte
		status  string
	)
	err := row.Scan(&job.ID, &job.Type, &payload, &status, &job.LockedBy, &job.LeaseExpiresAt, &job.ClaimToken, &job.Attempts,
		&job.MaxAttempts, &job.LastError, &job.CompletedAt, &job.CreatedAt, &job.UpdatedAt)
	if err != nil {
		return dispatchr.Job{}, err
	}
	job.Payload = json.RawMessage(payload)
	job.Status = dispatchr.Status(status)
	return job, nil
}
