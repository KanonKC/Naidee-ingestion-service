package foodrun

import (
	"context"
	stderrors "errors"
	"fmt"

	"event/ingestion-service/internal/runmeta"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	db *pgxpool.Pool
}

func NewRepository(db *pgxpool.Pool) *Repository { return &Repository{db: db} }

// Create opens a run row up front, so the trigger has an id to hand back and a
// crashed process leaves a record behind.
func (r *Repository) Create(ctx context.Context, postLimit int) (int64, error) {
	meta := runmeta.From(ctx)
	var id int64
	err := r.db.QueryRow(ctx,
		`INSERT INTO food_runs (status, post_limit, trigger, triggered_by) VALUES ($1, $2, $3, $4) RETURNING id`,
		StatusRunning, postLimit, meta.Trigger, meta.TriggeredBy,
	).Scan(&id)
	if err != nil {
		return 0, fmt.Errorf("create food_run: %w", err)
	}
	return id, nil
}

// SetBatch records the Anthropic batch id the moment the batch is accepted.
func (r *Repository) SetBatch(ctx context.Context, id int64, batchID string, postsSubmitted int) error {
	if _, err := r.db.Exec(ctx,
		`UPDATE food_runs SET batch_id = $2, posts_submitted = $3, status = $4 WHERE id = $1`,
		id, batchID, postsSubmitted, StatusPolling,
	); err != nil {
		return fmt.Errorf("set food_run batch: %w", err)
	}
	return nil
}

// Finish stamps the terminal status and the counters.
func (r *Repository) Finish(ctx context.Context, f FinishFoodRun) error {
	if _, err := r.db.Exec(ctx, `
		UPDATE food_runs
		SET status = $2, posts_fetched = $3, posts_new = $4, posts_submitted = $5, posts_succeeded = $6,
		    posts_failed = $7, places_new = $8, places_geocoded = $9, places_not_found = $10,
		    error = $11, finished_at = now()
		WHERE id = $1`,
		f.ID, f.Status, f.PostsFetched, f.PostsNew, f.PostsSubmitted, f.PostsSucceeded,
		f.PostsFailed, f.PlacesNew, f.PlacesGeocoded, f.PlacesNotFound, f.Error,
	); err != nil {
		return fmt.Errorf("finish food_run: %w", err)
	}
	return nil
}

// Get returns one run, or nil when it does not exist.
func (r *Repository) Get(ctx context.Context, id int64) (*FoodRun, error) {
	var run FoodRun
	err := r.db.QueryRow(ctx, `
		SELECT id, batch_id, status, post_limit, posts_fetched, posts_new, posts_submitted, posts_succeeded,
		       posts_failed, places_new, places_geocoded, places_not_found, started_at, finished_at, error
		FROM food_runs WHERE id = $1`, id,
	).Scan(
		&run.ID, &run.BatchID, &run.Status, &run.PostLimit, &run.PostsFetched, &run.PostsNew, &run.PostsSubmitted, &run.PostsSucceeded,
		&run.PostsFailed, &run.PlacesNew, &run.PlacesGeocoded, &run.PlacesNotFound, &run.StartedAt, &run.FinishedAt, &run.Error,
	)
	if stderrors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get food_run: %w", err)
	}
	return &run, nil
}
