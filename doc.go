// Package dispatchr runs background jobs stored in a database.
//
// An application registers a [Handler] for each job type in a [Registry] and
// gives it to a [Worker], which claims jobs from a [Store].
//
// # Leases and recovery
//
// A claim gives a worker a lease, which is ownership that expires, and a claim
// token, which proves that the ownership is current. The worker renews the lease
// while the handler runs (the heartbeat), every third of the lease duration. The
// duration is 30 seconds unless set with [WithLeaseDuration].
//
// If a worker dies, its lease expires and another worker may claim the job, as
// long as the job has attempts left. A job abandoned on its last attempt
// currently stays "processing".
//
// If a running worker loses a lease, it cancels the handler's context and records
// no outcome. [context.Cause] on that context gives the reason.
//
// # Delivery
//
// A job may run more than once. For example, a worker can send an email and
// crash before saving that the job completed. Handlers must be idempotent:
// running one twice must have the same effect as running it once.
//
// Preventing duplicate submissions of the same work is not implemented yet.
//
// A handler error marks the job "failed". Failed jobs are not retried.
package dispatchr
