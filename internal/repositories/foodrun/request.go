package foodrun

import "time"

// Values of food_runs.status.
const (
	// StatusRunning covers fetching posts, and everything after the batch.
	StatusRunning = "running"
	// StatusPolling means the batch was accepted and is being waited on.
	StatusPolling   = "polling"
	StatusCompleted = "completed"
	// StatusPartial is a run that did its work on fewer posts than asked for,
	// because Instagram stopped answering.
	StatusPartial = "partial"
	StatusFailed  = "failed"
)

// Counters is what a run did, as stored on its row.
type Counters struct {
	PostsFetched   int `json:"posts_fetched"`
	PostsNew       int `json:"posts_new"`
	PostsSubmitted int `json:"posts_submitted"`
	PostsSucceeded int `json:"posts_succeeded"`
	PostsFailed    int `json:"posts_failed"`
	PlacesNew      int `json:"places_new"`
	PlacesGeocoded int `json:"places_geocoded"`
	PlacesNotFound int `json:"places_not_found"`
}

// FinishFoodRun closes out a run.
type FinishFoodRun struct {
	ID     int64
	Status string
	Counters
	Error *string
}

// FoodRun is a row of food_runs, as served by GET /api/v1/admin/food/runs/{id}.
type FoodRun struct {
	ID        int64   `json:"id"`
	BatchID   *string `json:"batch_id"`
	Status    string  `json:"status"`
	PostLimit int     `json:"post_limit"`
	Counters
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at"`
	Error      *string    `json:"error"`
}
