package filterrun

// Run statuses written to filter_runs.status. Same vocabulary as
// processing_runs — the two jobs have the same lifecycle.
const (
	// StatusSubmitted is the opening state: the row exists, the batch does not yet.
	StatusSubmitted = "submitted"
	// StatusPolling means the batch was accepted and is being waited on.
	StatusPolling   = "polling"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
)
