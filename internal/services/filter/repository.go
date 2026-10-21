package filter

import (
	"context"

	"event/ingestion-service/internal/repositories/filterrun"
	"event/ingestion-service/internal/repositories/igrawpost"
)

// As in processing, these interfaces are declared on the consumer side so the
// orchestration logic is testable without a database. The real repositories
// satisfy them implicitly.

type IgRawPostRepository interface {
	ListUnfiltered(ctx context.Context, limit int) ([]igrawpost.UnfilteredPost, error)
	MarkNotEventForCaptionless(ctx context.Context) (int64, error)
	SetIsEvent(ctx context.Context, id int64, isEvent bool) error
}

type FilterRunRepository interface {
	Create(ctx context.Context, status string) (int64, error)
	SetBatch(ctx context.Context, id int64, batchID string, postsSubmitted int) error
	Finish(ctx context.Context, request filterrun.FinishFilterRun) error
	Get(ctx context.Context, id int64) (*filterrun.FilterRun, error)
}
