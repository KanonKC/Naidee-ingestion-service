package filterrun

import "time"

// FinishFilterRun closes out a run with its final status and counters.
type FinishFilterRun struct {
	ID             int64
	Status         string
	PostsSubmitted int
	PostsSucceeded int
	PostsFailed    int
	EventsFound    int
	Error          *string
}

// FilterRun is a row of filter_runs, as served by GET /api/v1/admin/filter/runs/{id}.
type FilterRun struct {
	ID             int64      `json:"id"`
	BatchID        *string    `json:"batch_id"`
	Status         string     `json:"status"`
	PostsSubmitted int        `json:"posts_submitted"`
	PostsSucceeded int        `json:"posts_succeeded"`
	PostsFailed    int        `json:"posts_failed"`
	EventsFound    int        `json:"events_found"`
	StartedAt      time.Time  `json:"started_at"`
	FinishedAt     *time.Time `json:"finished_at"`
	Error          *string    `json:"error"`
}
