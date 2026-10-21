package ingestionrun

import "time"

// FinishIngestionRun closes out a run with its final status and counters.
type FinishIngestionRun struct {
	ID            int64
	Status        string
	SourcesTotal  int
	SourcesOK     int
	SourcesFailed int
	PostsNew      int
	PostsUpdated  int
	Error         *string
}

// IngestionRun is a row of ingestion_runs, as served by GET /api/v1/admin/ingestion/runs/{id}.
type IngestionRun struct {
	ID            int64      `json:"id"`
	SourceKind    string     `json:"source_kind"`
	Status        string     `json:"status"`
	SourcesTotal  int        `json:"sources_total"`
	SourcesOK     int        `json:"sources_ok"`
	SourcesFailed int        `json:"sources_failed"`
	PostsNew      int        `json:"posts_new"`
	PostsUpdated  int        `json:"posts_updated"`
	StartedAt     time.Time  `json:"started_at"`
	FinishedAt    *time.Time `json:"finished_at"`
	Error         *string    `json:"error"`
}
