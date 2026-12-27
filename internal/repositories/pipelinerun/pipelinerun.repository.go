// Package pipelinerun holds queries that span all the run tables.
package pipelinerun

import (
	"context"
	"fmt"

	"event/ingestion-service/internal/logging"

	"github.com/jackc/pgx/v5/pgxpool"
)

// OrphanedRunError is written to a run that was still open when the process
// that owned it stopped.
const OrphanedRunError = "interrupted by restart: the process that owned this run stopped before it finished"

type Repository struct {
	db     *pgxpool.Pool
	logger *logging.TLogger
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db, logger: logging.New(logging.LayerRepository)}
}

// CloseOrphaned fails every run left open by a previous process. It must only
// run at boot, before any scheduler or trigger can open a new run: this
// service is a single replica, so at that moment nothing can legitimately be
// in flight. Without it, a crash leaves rows on running/polling forever and
// the admin page shows a run that will never end.
//
// For filter and processing the Anthropic batch keeps running on its own;
// its posts stay pending and the next run resubmits them, as after a timeout.
func (r *Repository) CloseOrphaned(ctx context.Context) (map[string]int64, error) {
	logger := r.logger.SetContext("repository.pipelineRun.closeOrphaned", logging.SetContextOptions{Silent: true})

	queries := map[string]string{
		"ingestion":  `UPDATE ingestion_runs SET status = 'failed', finished_at = now(), error = $1 WHERE status = 'running'`,
		"filter":     `UPDATE filter_runs SET status = 'failed', finished_at = now(), error = $1 WHERE status IN ('submitted', 'polling')`,
		"processing": `UPDATE processing_runs SET status = 'failed', finished_at = now(), error = $1 WHERE status IN ('submitted', 'polling')`,
		"transit":    `UPDATE transit_runs SET status = 'failed', finished_at = now(), error = $1 WHERE status = 'running'`,
		"walking":    `UPDATE walking_runs SET status = 'failed', finished_at = now(), error = $1 WHERE status = 'running'`,
		"food":       `UPDATE food_runs SET status = 'failed', finished_at = now(), error = $1 WHERE status IN ('running', 'polling')`,
	}

	closed := make(map[string]int64, len(queries))
	for step, query := range queries {
		tag, err := r.db.Exec(ctx, query, OrphanedRunError)
		if err != nil {
			logger.Error(logging.Meta{Message: "Failed to close orphaned runs", Data: map[string]any{"step": step}, Error: err})
			return closed, fmt.Errorf("close orphaned %s runs: %w", step, err)
		}
		closed[step] = tag.RowsAffected()
	}
	return closed, nil
}
