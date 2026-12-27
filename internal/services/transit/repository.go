package transit

import (
	"context"
	"time"

	"event/ingestion-service/internal/repositories/transit"
	"event/ingestion-service/internal/repositories/transitrun"
	"event/ingestion-service/internal/repositories/walkingrun"
)

// Repository is the consumer-side view of repositories/transit, so the
// tagging logic is testable without a database.
type Repository interface {
	LastRefreshedAt(ctx context.Context) (*time.Time, error)
	ReplaceStations(ctx context.Context, stations []transit.UpsertStation, links []transit.UpsertLink) error
	ListStations(ctx context.Context) ([]transit.Station, error)
	ListPinnedVenues(ctx context.Context, afterID int64, limit int) ([]transit.PinnedVenue, error)
	ListUntaggedVenues(ctx context.Context, limit int) ([]transit.PinnedVenue, error)
	SetVenueStations(ctx context.Context, venueID int64, stations []transit.VenueStation) error
	ListPinnedFoodPlaces(ctx context.Context, afterID int64, limit int) ([]transit.PinnedVenue, error)
	ListUntaggedFoodPlaces(ctx context.Context, limit int) ([]transit.PinnedVenue, error)
	SetFoodPlaceStations(ctx context.Context, placeID int64, stations []transit.VenueStation) error
}

// RunRepository is the consumer-side view of repositories/transitrun.
type RunRepository interface {
	Create(ctx context.Context) (int64, error)
	Finish(ctx context.Context, request transitrun.FinishTransitRun) error
	Get(ctx context.Context, id int64) (*transitrun.TransitRun, error)
}

// WalkingRunRepository is the consumer-side view of repositories/walkingrun.
type WalkingRunRepository interface {
	Create(ctx context.Context, router string) (int64, error)
	Finish(ctx context.Context, request walkingrun.FinishWalkingRun) error
	Get(ctx context.Context, id int64) (*walkingrun.WalkingRun, error)
}
