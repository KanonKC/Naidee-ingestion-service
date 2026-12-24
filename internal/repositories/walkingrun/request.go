package walkingrun

import "time"

// FinishWalkingRun closes out a run with its final status and counters.
type FinishWalkingRun struct {
	ID                int64
	Status            string
	VenuesUpdated     int
	VenuesFailed      int
	VenuesWithStation int
	Error             *string
}

// WalkingRun is a row of walking_runs, as served by GET /api/v1/admin/walking/runs/{id}.
type WalkingRun struct {
	ID     int64  `json:"id"`
	Status string `json:"status"`
	// Router is what the times came from: osrm, or haversine (the estimate).
	Router            string     `json:"router"`
	VenuesUpdated     int        `json:"venues_updated"`
	VenuesFailed      int        `json:"venues_failed"`
	VenuesWithStation int        `json:"venues_with_station"`
	StartedAt         time.Time  `json:"started_at"`
	FinishedAt        *time.Time `json:"finished_at"`
	Error             *string    `json:"error"`
}
