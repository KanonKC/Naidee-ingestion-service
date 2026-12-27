package transit

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// The venue queries, for the places of the food map.

// ListUntaggedFoodPlaces returns places with a pin and transit_tagged_at IS NULL.
func (r *Repository) ListUntaggedFoodPlaces(ctx context.Context, limit int) ([]PinnedVenue, error) {
	return r.listFoodPlaces(ctx, `
		SELECT id, lat, lng FROM food_places
		WHERE transit_tagged_at IS NULL AND merged_into_id IS NULL AND lat IS NOT NULL AND lng IS NOT NULL
		ORDER BY id
		LIMIT $1`, limit)
}

// ListPinnedFoodPlaces pages through every place with a pin by id.
func (r *Repository) ListPinnedFoodPlaces(ctx context.Context, afterID int64, limit int) ([]PinnedVenue, error) {
	return r.listFoodPlaces(ctx, `
		SELECT id, lat, lng FROM food_places
		WHERE id > $1 AND merged_into_id IS NULL AND lat IS NOT NULL AND lng IS NOT NULL
		ORDER BY id
		LIMIT $2`, afterID, limit)
}

func (r *Repository) listFoodPlaces(ctx context.Context, query string, args ...any) ([]PinnedVenue, error) {
	rows, err := r.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list food places: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (PinnedVenue, error) {
		var v PinnedVenue
		err := row.Scan(&v.ID, &v.Lat, &v.Lng)
		return v, err
	})
}

// SetFoodPlaceStations replaces a place's food_place_transit rows and stamps
// transit_tagged_at, in one transaction.
func (r *Repository) SetFoodPlaceStations(ctx context.Context, placeID int64, stations []VenueStation) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin food place tagging: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `DELETE FROM food_place_transit WHERE place_id = $1`, placeID); err != nil {
		return fmt.Errorf("clear food place stations: %w", err)
	}
	for _, s := range stations {
		if _, err := tx.Exec(ctx,
			`INSERT INTO food_place_transit (place_id, station_id, walk_min, distance_m) VALUES ($1,$2,$3,$4)`,
			placeID, s.StationID, s.WalkMin, s.DistanceM,
		); err != nil {
			return fmt.Errorf("insert food place station: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE food_places SET transit_tagged_at = now() WHERE id = $1`, placeID); err != nil {
		return fmt.Errorf("stamp food place tagged: %w", err)
	}
	return tx.Commit(ctx)
}
