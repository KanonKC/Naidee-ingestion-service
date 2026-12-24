// Package walkingrun records walking time recalculations started from the admin
// page in walking_runs. The table is owned (migrated) by Core-Service.
package walkingrun

import (
	"context"
	stderrors "errors"
	"fmt"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/runmeta"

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

// Create opens a run row up front, so the trigger has a run id to hand back
// and a crashed process still leaves a record behind.
func (r *Repository) Create(ctx context.Context, router string) (int64, error) {
	logger := r.logger.SetContext("repository.walkingRun.create", logging.SetContextOptions{Silent: true})

	const query = `INSERT INTO walking_runs (status, router, trigger, triggered_by) VALUES ($1, $2, $3, $4) RETURNING id`

	meta := runmeta.From(ctx)
	var id int64
	if err := r.db.QueryRow(ctx, query, StatusRunning, router, meta.Trigger, meta.TriggeredBy).Scan(&id); err != nil {
		logger.Error(logging.Meta{Message: "Failed to create walking run", Error: err})
		return 0, fmt.Errorf("create walking_run: %w", err)
	}
	return id, nil
}

// Finish stamps the terminal status and the counters for the run.
func (r *Repository) Finish(ctx context.Context, request FinishWalkingRun) error {
	logger := r.logger.SetContext("repository.walkingRun.finish", logging.SetContextOptions{Silent: true})

	const query = `
		UPDATE walking_runs
		SET status = $2,
		    venues_updated = $3,
		    venues_failed = $4,
		    venues_with_station = $5,
		    error = $6,
		    finished_at = now()
		WHERE id = $1`

	if _, err := r.db.Exec(ctx, query, request.ID, request.Status, request.VenuesUpdated,
		request.VenuesFailed, request.VenuesWithStation, request.Error); err != nil {
		logger.Error(logging.Meta{Message: "Failed to finish walking run", Data: map[string]any{"run_id": request.ID}, Error: err})
		return fmt.Errorf("finish walking_run: %w", err)
	}
	return nil
}

// Get returns one run, or nil when it does not exist.
func (r *Repository) Get(ctx context.Context, id int64) (*WalkingRun, error) {
	logger := r.logger.SetContext("repository.walkingRun.get", logging.SetContextOptions{Silent: true})

	const query = `
		SELECT id, status, router, venues_updated, venues_failed, venues_with_station, started_at, finished_at, error
		FROM walking_runs
		WHERE id = $1`

	var run WalkingRun
	err := r.db.QueryRow(ctx, query, id).Scan(
		&run.ID, &run.Status, &run.Router, &run.VenuesUpdated, &run.VenuesFailed,
		&run.VenuesWithStation, &run.StartedAt, &run.FinishedAt, &run.Error,
	)
	if stderrors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to get walking run", Data: map[string]any{"run_id": id}, Error: err})
		return nil, fmt.Errorf("get walking_run: %w", err)
	}
	return &run, nil
}
