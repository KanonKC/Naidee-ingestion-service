package walkingrun

// Run statuses written to walking_runs.status.
const (
	StatusRunning   = "running"
	StatusCompleted = "completed"
	// StatusPartial means the run got through every venue but some failed.
	StatusPartial = "partial"
	StatusFailed  = "failed"
)
