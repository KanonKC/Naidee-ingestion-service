// Package transitrun records station refreshes started from the admin page in
// transit_runs. The table is owned (migrated) by Core-Service.
package transitrun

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
func (r *Repository) Create(ctx context.Context) (int64, error) {
	logger := r.logger.SetContext("repository.transitRun.create", logging.SetContextOptions{Silent: true})

	const query = `INSERT INTO transit_runs (status, trigger, triggered_by) VALUES ($1, $2, $3) RETURNING id`

	meta := runmeta.From(ctx)
	var id int64
	if err := r.db.QueryRow(ctx, query, StatusRunning, meta.Trigger, meta.TriggeredBy).Scan(&id); err != nil {
		logger.Error(logging.Meta{Message: "Failed to create transit run", Error: err})
		return 0, fmt.Errorf("create transit_run: %w", err)
	}
	return id, nil
}

// Finish stamps the terminal status and the counter for the run.
func (r *Repository) Finish(ctx context.Context, request FinishTransitRun) error {
	logger := r.logger.SetContext("repository.transitRun.finish", logging.SetContextOptions{Silent: true})

	const query = `
		UPDATE transit_runs
		SET status = $2,
		    stations_fetched = $3,
		    error = $4,
		    finished_at = now()
		WHERE id = $1`

	if _, err := r.db.Exec(ctx, query, request.ID, request.Status, request.StationsFetched, request.Error); err != nil {
		logger.Error(logging.Meta{Message: "Failed to finish transit run", Data: map[string]any{"run_id": request.ID}, Error: err})
		return fmt.Errorf("finish transit_run: %w", err)
	}
	return nil
}

// Get returns one run, or nil when it does not exist.
func (r *Repository) Get(ctx context.Context, id int64) (*TransitRun, error) {
	logger := r.logger.SetContext("repository.transitRun.get", logging.SetContextOptions{Silent: true})

	const query = `
		SELECT id, status, stations_fetched, started_at, finished_at, error
		FROM transit_runs
		WHERE id = $1`

	var run TransitRun
	err := r.db.QueryRow(ctx, query, id).Scan(
		&run.ID, &run.Status, &run.StationsFetched, &run.StartedAt, &run.FinishedAt, &run.Error,
	)
	if stderrors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to get transit run", Data: map[string]any{"run_id": id}, Error: err})
		return nil, fmt.Errorf("get transit_run: %w", err)
	}
	return &run, nil
}
