package venue

import (
	"context"
	stderrors "errors"
	"fmt"

	"event/ingestion-service/internal/logging"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	db     *pgxpool.Pool
	logger *logging.TLogger
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db, logger: logging.New(logging.LayerRepository)}
}

// FindByNormalizedName looks up a venue by its normalized name, then by its
// other names (venue_aliases). It returns nil when there is no match. This is
// the cache that keeps a venue seen in fifty posts from being geocoded fifty
// times.
func (r *Repository) FindByNormalizedName(ctx context.Context, nameNormalized string) (*Match, error) {
	logger := r.logger.SetContext("repository.venue.findByNormalizedName", logging.SetContextOptions{Silent: true})

	const query = `
		SELECT id, name, detail_text FROM (
		    SELECT id, name, NULL::text AS detail_text, 0 AS priority
		    FROM venues
		    WHERE name_normalized = $1
		    UNION ALL
		    SELECT v.id, v.name, a.detail_text, 1
		    FROM venue_aliases a
		    JOIN venues v ON v.id = a.venue_id
		    WHERE a.name_normalized = $1
		) matches
		ORDER BY priority
		LIMIT 1`

	var found Match
	err := r.db.QueryRow(ctx, query, nameNormalized).Scan(&found.ID, &found.Name, &found.DetailText)
	if stderrors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to find venue", Data: map[string]any{"name_normalized": nameNormalized}, Error: err})
		return nil, fmt.Errorf("find venue by normalized name: %w", err)
	}
	return &found, nil
}

// FindCovering returns the nearest venue whose radius covers the point, or nil.
// A venue without a radius_m of its own uses defaultRadiusM.
func (r *Repository) FindCovering(ctx context.Context, lat, lng float64, defaultRadiusM int) (*Nearby, error) {
	logger := r.logger.SetContext("repository.venue.findCovering", logging.SetContextOptions{Silent: true})

	// Haversine over every pinned venue. The table holds hundreds of rows and
	// this runs once per new name, so there is nothing for an index to save.
	const query = `
		SELECT id, name, distance_m FROM (
		    SELECT id, name, radius_m,
		           2 * 6371000 * asin(least(1, sqrt(
		               power(sin(radians(lat - $1) / 2), 2) +
		               cos(radians($1)) * cos(radians(lat)) * power(sin(radians(lng - $2) / 2), 2)
		           ))) AS distance_m
		    FROM venues
		    WHERE lat IS NOT NULL AND lng IS NOT NULL
		) pinned
		WHERE distance_m <= COALESCE(radius_m, $3)
		ORDER BY distance_m, (radius_m IS NULL), id
		LIMIT 1`

	var found Nearby
	err := r.db.QueryRow(ctx, query, lat, lng, defaultRadiusM).Scan(&found.ID, &found.Name, &found.DistanceM)
	if stderrors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to find a covering venue", Data: map[string]any{"lat": lat, "lng": lng}, Error: err})
		return nil, fmt.Errorf("find covering venue: %w", err)
	}
	return &found, nil
}

// CreateAlias records another name of a venue. A name that is already an alias
// is left as it is: an admin may have pointed it elsewhere in the meantime.
func (r *Repository) CreateAlias(ctx context.Context, request CreateAlias) error {
	logger := r.logger.SetContext("repository.venue.createAlias", logging.SetContextOptions{Silent: true})

	const query = `
		INSERT INTO venue_aliases (venue_id, name, name_normalized, detail_text)
		VALUES ($1,$2,$3,$4)
		ON CONFLICT (name_normalized) DO NOTHING`

	if _, err := r.db.Exec(ctx, query, request.VenueID, request.Name, request.NameNormalized, request.DetailText); err != nil {
		logger.Error(logging.Meta{Message: "Failed to create venue alias", Data: map[string]any{"venue_id": request.VenueID, "name": request.Name}, Error: err})
		return fmt.Errorf("create venue alias: %w", err)
	}
	return nil
}

// Create inserts a venue and returns its id.
//
// The ON CONFLICT clause is a no-op update that exists purely so the statement
// still RETURNs an id when the row was created in between our lookup and this
// insert. Without it the race would surface as a constraint violation and cost
// the post its venue for no good reason.
func (r *Repository) Create(ctx context.Context, request CreateVenue) (int64, error) {
	logger := r.logger.SetContext("repository.venue.create", logging.SetContextOptions{Silent: true})

	const query = `
		INSERT INTO venues (name, name_normalized, name_th, address_text, lat, lng, geocoded_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7)
		ON CONFLICT (name_normalized) DO UPDATE SET name = venues.name
		RETURNING id`

	var id int64
	err := r.db.QueryRow(ctx, query,
		request.Name,
		request.NameNormalized,
		request.NameTH,
		request.AddressText,
		request.Lat,
		request.Lng,
		request.GeocodedAt,
	).Scan(&id)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to create venue", Data: map[string]any{"name": request.Name}, Error: err})
		return 0, fmt.Errorf("create venue: %w", err)
	}
	return id, nil
}
