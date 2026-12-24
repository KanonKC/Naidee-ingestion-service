package transitrun

import "time"

// FinishTransitRun closes out a run with its final status and counter.
type FinishTransitRun struct {
	ID              int64
	Status          string
	StationsFetched int
	Error           *string
}

// TransitRun is a row of transit_runs, as served by GET /api/v1/admin/transit/runs/{id}.
type TransitRun struct {
	ID              int64      `json:"id"`
	Status          string     `json:"status"`
	StationsFetched int        `json:"stations_fetched"`
	StartedAt       time.Time  `json:"started_at"`
	FinishedAt      *time.Time `json:"finished_at"`
	Error           *string    `json:"error"`
}
