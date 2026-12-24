// Package filterswitch picks the is_event backend at the start of each run, so
// FILTER_PROVIDER can be changed from the admin page without a restart.
package filterswitch

import (
	"context"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/providers/typesafe"
)

// Switch is a claude.FilterClient over both backends. Only SubmitFilter looks
// at the setting; polling and fetching follow the batch id back to whichever
// backend made it, so a change halfway through a run cannot orphan its batch.
type Switch struct {
	src    config.Source
	claude claude.FilterClient
	jev    claude.FilterClient
}

var _ claude.FilterClient = (*Switch)(nil)

func New(cfg config.Source) *Switch {
	return &Switch{src: cfg, claude: claude.NewFilter(cfg), jev: typesafe.NewFilter(cfg)}
}

func (s *Switch) SubmitFilter(ctx context.Context, reqs []claude.FilterRequest) (string, error) {
	if s.src.Get().Filter.Provider == config.FilterProviderJEV {
		return s.jev.SubmitFilter(ctx, reqs)
	}
	return s.claude.SubmitFilter(ctx, reqs)
}

func (s *Switch) PollFilter(ctx context.Context, batchID string) (claude.BatchStatus, error) {
	return s.owner(batchID).PollFilter(ctx, batchID)
}

func (s *Switch) FetchFilterResults(ctx context.Context, batchID string) ([]claude.FilterResult, error) {
	return s.owner(batchID).FetchFilterResults(ctx, batchID)
}

func (s *Switch) owner(batchID string) claude.FilterClient {
	if typesafe.OwnsBatch(batchID) {
		return s.jev
	}
	return s.claude
}
