package filterswitch

import (
	"context"
	"testing"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/claude"
)

type fakeClient struct {
	id                      string
	submits, polls, fetches int
}

func (f *fakeClient) SubmitFilter(context.Context, []claude.FilterRequest) (string, error) {
	f.submits++
	return f.id, nil
}
func (f *fakeClient) PollFilter(context.Context, string) (claude.BatchStatus, error) {
	f.polls++
	return claude.BatchStatus{Ended: true}, nil
}
func (f *fakeClient) FetchFilterResults(context.Context, string) ([]claude.FilterResult, error) {
	f.fetches++
	return nil, nil
}

func TestProviderChangeAppliesToTheNextRunOnly(t *testing.T) {
	ctx := context.Background()
	store := config.NewStore(&config.Configurations{Filter: config.FilterConfigurations{Provider: config.FilterProviderClaude}})
	onClaude, onJEV := &fakeClient{id: "msgbatch_1"}, &fakeClient{id: "jev-1-1"}
	s := &Switch{src: store, claude: onClaude, jev: onJEV}

	first, _ := s.SubmitFilter(ctx, nil)
	store.Set(&config.Configurations{Filter: config.FilterConfigurations{Provider: config.FilterProviderJEV}})

	// The run in flight finishes on the backend that owns its batch.
	_, _ = s.PollFilter(ctx, first)
	_, _ = s.FetchFilterResults(ctx, first)
	if onClaude.polls != 1 || onClaude.fetches != 1 || onJEV.polls+onJEV.fetches != 0 {
		t.Fatalf("batch %s left its backend: claude %+v, jev %+v", first, onClaude, onJEV)
	}

	second, _ := s.SubmitFilter(ctx, nil)
	_, _ = s.FetchFilterResults(ctx, second)
	if onJEV.submits != 1 || onJEV.fetches != 1 || onClaude.submits != 1 {
		t.Fatalf("the next run did not switch: claude %+v, jev %+v", onClaude, onJEV)
	}
}
