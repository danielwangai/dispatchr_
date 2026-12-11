package dispatchr

import (
	"context"
	"errors"
	"time"
)

var (
	// ErrNotFound indicates that a job does not exist.
	ErrNotFound = errors.New("job not found")
	// ErrNoJobAvailable indicates that there are no pending jobs to claim.
	ErrNoJobAvailable = errors.New("no job available")
	// ErrInvalidState indicates that a job cannot make the requested transition.
	ErrInvalidState = errors.New("invalid job state")
	// ErrStaleClaim indicates that a worker no longer owns the job claim it is
	// attempting to transition.
	ErrStaleClaim = errors.New("stale job claim")
)

// Store persists jobs and coordinates their lifecycle transitions.
// Database adapters such as PostgreSQL implement this interface.
//
// Complete, Fail and RenewLease act only on a processing job whose current claim
// token matches the one given. Otherwise they change nothing and return
// ErrNotFound (no such job), ErrInvalidState (the job is not processing) or
// ErrStaleClaim (the token has been replaced).
type Store interface {
	Create(ctx context.Context, job Job) error
	Get(ctx context.Context, id string) (Job, error)
	// ClaimNext takes a pending job, or a processing job whose lease has expired,
	// if it has attempts left. It counts the attempt and sets a new owner, lease
	// expiry and claim token. Only one caller may win a given claim.
	ClaimNext(ctx context.Context, workerID string, leaseDuration time.Duration) (Job, error)
	Complete(ctx context.Context, id, claimToken string) error
	Fail(ctx context.Context, id, claimToken, reason string) error
	RenewLease(ctx context.Context, id, claimToken string, leaseDuration time.Duration) error
}
