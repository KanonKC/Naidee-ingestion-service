package transit

import (
	"context"
	"fmt"
	"time"

	"event/ingestion-service/internal/logging"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Repository reads and writes transit_stations and venue_transit, and the
// venues.transit_tagged_at queue column. The tables are owned (migrated) by
// Core-Service.
type Repository struct {
	db     *pgxpool.Pool
	logger *logging.TLogger
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db, logger: logging.New(logging.LayerRepository)}
}

// LastRefreshedAt is when the station list was last pulled. nil when the
// table is empty — the first run always refreshes.
func (r *Repository) LastRefreshedAt(ctx context.Context) (*time.Time, error) {
	var last *time.Time
	if err := r.db.QueryRow(ctx, `SELECT max(refreshed_at) FROM transit_stations`).Scan(&last); err != nil {
		return nil, fmt.Errorf("read station refresh time: %w", err)
	}
	return last, nil
}

// ReplaceStations makes transit_stations equal to stations and transit_links
// equal to links in one transaction: upsert every station, delete the ones OSM
// no longer lists (their venue_transit and transit_links rows go with them by
// cascade), rewrite every link, then clear transit_tagged_at of every venue and food place so
// the next pass re-matches against the new list.
func (r *Repository) ReplaceStations(ctx context.Context, stations []UpsertStation, links []UpsertLink) error {
	logger := r.logger.SetContext("repository.transit.replaceStations", logging.SetContextOptions{Silent: true})

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin station refresh: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	refreshedAt := time.Now()
	const upsert = `
		INSERT INTO transit_stations (osm_id, name, name_th, line, lat, lng, refreshed_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (osm_id, line) DO UPDATE SET
			name = EXCLUDED.name,
			name_th = EXCLUDED.name_th,
			lat = EXCLUDED.lat,
			lng = EXCLUDED.lng,
			refreshed_at = EXCLUDED.refreshed_at`

	batch := &pgx.Batch{}
	for _, s := range stations {
		batch.Queue(upsert, s.OSMID, s.Name, s.NameTH, s.Line, s.Lat, s.Lng, refreshedAt)
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		logger.Error(logging.Meta{Message: "Failed to upsert stations", Error: err})
		return fmt.Errorf("upsert stations: %w", err)
	}

	if _, err := tx.Exec(ctx, `DELETE FROM transit_stations WHERE refreshed_at < $1`, refreshedAt); err != nil {
		return fmt.Errorf("delete stale stations: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM transit_links`); err != nil {
		return fmt.Errorf("clear station links: %w", err)
	}
	// A link whose end is not among the stations just written matches no row
	// and is dropped, rather than failing the whole refresh.
	const insertLink = `
		INSERT INTO transit_links (from_station_id, to_station_id, kind, distance_m)
		SELECT f.id, t.id, $5, $6
		FROM transit_stations f, transit_stations t
		WHERE f.osm_id = $1 AND f.line = $2 AND t.osm_id = $3 AND t.line = $4
		ON CONFLICT (from_station_id, to_station_id) DO NOTHING`
	linkBatch := &pgx.Batch{}
	for _, l := range links {
		linkBatch.Queue(insertLink, l.FromOSMID, l.FromLine, l.ToOSMID, l.ToLine, l.Kind, l.DistanceM)
	}
	if err := tx.SendBatch(ctx, linkBatch).Close(); err != nil {
		logger.Error(logging.Meta{Message: "Failed to insert station links", Error: err})
		return fmt.Errorf("insert station links: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE venues SET transit_tagged_at = NULL WHERE transit_tagged_at IS NOT NULL`); err != nil {
		return fmt.Errorf("queue venues for retagging: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE food_places SET transit_tagged_at = NULL WHERE transit_tagged_at IS NOT NULL`); err != nil {
		return fmt.Errorf("queue food places for retagging: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit station refresh: %w", err)
	}
	return nil
}

// ListStations returns every station.
func (r *Repository) ListStations(ctx context.Context) ([]Station, error) {
	rows, err := r.db.Query(ctx, `SELECT id, name, line, lat, lng FROM transit_stations`)
	if err != nil {
		return nil, fmt.Errorf("list stations: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Station, error) {
		var s Station
		err := row.Scan(&s.ID, &s.Name, &s.Line, &s.Lat, &s.Lng)
		return s, err
	})
}

// ListUntaggedVenues returns venues with a pin and transit_tagged_at IS NULL.
// A venue without coordinates is skipped: it has nothing to match yet, and
// gets picked up once geocoding or an admin gives it a pin.
func (r *Repository) ListUntaggedVenues(ctx context.Context, limit int) ([]PinnedVenue, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, lat, lng FROM venues
		WHERE transit_tagged_at IS NULL AND lat IS NOT NULL AND lng IS NOT NULL
		ORDER BY id
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list untagged venues: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (PinnedVenue, error) {
		var v PinnedVenue
		err := row.Scan(&v.ID, &v.Lat, &v.Lng)
		return v, err
	})
}

// ListPinnedVenues pages through every venue with a pin by id, matched before
// or not.
func (r *Repository) ListPinnedVenues(ctx context.Context, afterID int64, limit int) ([]PinnedVenue, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, lat, lng FROM venues
		WHERE id > $1 AND lat IS NOT NULL AND lng IS NOT NULL
		ORDER BY id
		LIMIT $2`, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("list pinned venues: %w", err)
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (PinnedVenue, error) {
		var v PinnedVenue
		err := row.Scan(&v.ID, &v.Lat, &v.Lng)
		return v, err
	})
}

// SetVenueStations replaces a venue's venue_transit rows and stamps
// transit_tagged_at, in one transaction. An empty list is valid: it records
// "no station within walking range" so the venue is not retried every run.
func (r *Repository) SetVenueStations(ctx context.Context, venueID int64, stations []VenueStation) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin venue tagging: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `DELETE FROM venue_transit WHERE venue_id = $1`, venueID); err != nil {
		return fmt.Errorf("clear venue stations: %w", err)
	}
	for _, s := range stations {
		if _, err := tx.Exec(ctx,
			`INSERT INTO venue_transit (venue_id, station_id, walk_min, distance_m) VALUES ($1,$2,$3,$4)`,
			venueID, s.StationID, s.WalkMin, s.DistanceM,
		); err != nil {
			return fmt.Errorf("insert venue station: %w", err)
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE venues SET transit_tagged_at = now() WHERE id = $1`, venueID); err != nil {
		return fmt.Errorf("stamp venue tagged: %w", err)
	}
	return tx.Commit(ctx)
}
