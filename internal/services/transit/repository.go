package transit

import (
	"context"
	"time"

	"event/ingestion-service/internal/repositories/transit"
	"event/ingestion-service/internal/repositories/transitrun"
)

// Repository is the consumer-side view of repositories/transit, so the
// tagging logic is testable without a database.
type Repository interface {
	LastRefreshedAt(ctx context.Context) (*time.Time, error)
	ReplaceStations(ctx context.Context, stations []transit.UpsertStation) error
	ListStations(ctx context.Context) ([]transit.Station, error)
	ListUntaggedVenues(ctx context.Context, limit int) ([]transit.UntaggedVenue, error)
	SetVenueStations(ctx context.Context, venueID int64, stations []transit.VenueStation) error
}

// RunRepository is the consumer-side view of repositories/transitrun.
type RunRepository interface {
	Create(ctx context.Context) (int64, error)
	Finish(ctx context.Context, request transitrun.FinishTransitRun) error
	Get(ctx context.Context, id int64) (*transitrun.TransitRun, error)
}
