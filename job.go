package dispatchr

import (
	"encoding/json"
	"time"
)

// Status describes a job's lifecycle state.
type Status string

const (
	StatusPending    Status = "pending"
	StatusProcessing Status = "processing"
	StatusCompleted  Status = "completed"
	StatusFailed     Status = "failed"
)

// Job is a unit of background work persisted and processed by Dispatchr.
type Job struct {
	ID      string
	Type    string
	Payload json.RawMessage
	Status  Status
	// for pending job value is nil and has value after a worker claims it(status hits processing)
	LockedBy       *string
	LeaseExpiresAt *time.Time
	ClaimToken     *string
	Attempts       int
	MaxAttempts    int
	LastError      *string
	CompletedAt    *time.Time
	CreatedAt      time.Time
	UpdatedAt      time.Time
}
