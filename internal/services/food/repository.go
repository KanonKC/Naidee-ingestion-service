package food

import (
	"context"

	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/repositories/foodplace"
	"event/ingestion-service/internal/repositories/foodrun"
	"event/ingestion-service/internal/repositories/igrawpost"
	"event/ingestion-service/internal/repositories/igsource"
	"event/ingestion-service/internal/repositories/llmcall"
	"event/ingestion-service/internal/services/postimage"
	"event/ingestion-service/internal/services/transit"
)

type SourceRepository interface {
	ListActiveFood(ctx context.Context) ([]igsource.IgSource, error)
	MarkSynced(ctx context.Context, id int64) error
	MarkFailed(ctx context.Context, request igsource.MarkFailedIgSource) (int, error)
}

type PostRepository interface {
	Upsert(ctx context.Context, request igrawpost.UpsertIgRawPost) (bool, error)
	ListUnprocessedFood(ctx context.Context, limit int) ([]igrawpost.UnprocessedPost, error)
}

type PlaceRepository interface {
	Upsert(ctx context.Context, place foodplace.UpsertFoodPlace) (id int64, created bool, err error)
	ListBranches(ctx context.Context, nameKey string) ([]int64, error)
	FinishPost(ctx context.Context, rawPostID int64, placeIDs []int64) error
	ListPending(ctx context.Context) ([]foodplace.PendingPlace, error)
	SetLocation(ctx context.Context, request foodplace.SetLocation) (mergedInto int64, err error)
	SetNotFound(ctx context.Context, id int64) error
}

type RunRepository interface {
	Create(ctx context.Context, postLimit int) (int64, error)
	SetBatch(ctx context.Context, id int64, batchID string, postsSubmitted int) error
	Finish(ctx context.Context, request foodrun.FinishFoodRun) error
	Get(ctx context.Context, id int64) (*foodrun.FoodRun, error)
}

// CallLogRepository stores every model request and answer for the admin page.
type CallLogRepository interface {
	EnsurePrompt(ctx context.Context, hash, step, body string) error
	InsertMany(ctx context.Context, calls []llmcall.CreateLLMCall) error
}

type MediaPager interface {
	DiscoverMediaPage(ctx context.Context, username string, limit int, after string) (*instagram.DiscoveryResult, error)
}

type TransitTagger interface {
	TagPending(ctx context.Context) (*transit.Summary, error)
}

type ImageKeeper interface {
	KeepPending(ctx context.Context) (*postimage.Summary, error)
}
