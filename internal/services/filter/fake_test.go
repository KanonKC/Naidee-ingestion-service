package filter

import (
	"context"
	"fmt"
	"sync"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/repositories/filterrun"
	"event/ingestion-service/internal/repositories/igrawpost"
)

func testConfig() *config.Configurations {
	return &config.Configurations{
		LLM: config.LLMConfigurations{
			FilterModel:     "claude-haiku-4-5",
			FilterMaxTokens: 50,
			FilterPostLimit: 20000,
			PollInterval:    time.Millisecond,
			PollTimeout:     time.Second,
		},
	}
}

// ---------------------------------------------------------------- raw posts

type fakeIgRawPostRepo struct {
	mu       sync.Mutex
	posts    []igrawpost.UnfilteredPost
	verdicts map[int64]bool
	// captionless is what MarkNotEventForCaptionless claims to have settled.
	captionless int64
	settleCalls int
	listErr     error
	setErr      error
}

func newFakeIgRawPostRepo(posts ...igrawpost.UnfilteredPost) *fakeIgRawPostRepo {
	return &fakeIgRawPostRepo{posts: posts, verdicts: map[int64]bool{}}
}

func (f *fakeIgRawPostRepo) ListUnfiltered(_ context.Context, limit int) ([]igrawpost.UnfilteredPost, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}

	f.mu.Lock()
	defer f.mu.Unlock()

	pending := make([]igrawpost.UnfilteredPost, 0, len(f.posts))
	for _, post := range f.posts {
		if _, judged := f.verdicts[post.ID]; !judged && len(pending) < limit {
			pending = append(pending, post)
		}
	}
	return pending, nil
}

func (f *fakeIgRawPostRepo) MarkNotEventForCaptionless(_ context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.settleCalls++
	return f.captionless, nil
}

func (f *fakeIgRawPostRepo) SetIsEvent(_ context.Context, id int64, isEvent bool) error {
	if f.setErr != nil {
		return f.setErr
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.verdicts[id] = isEvent
	return nil
}

// verdict reports the stored answer and whether there is one at all. A post
// with no verdict is one whose is_event is still NULL in the real table.
func (f *fakeIgRawPostRepo) verdict(id int64) (bool, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	value, ok := f.verdicts[id]
	return value, ok
}

// ---------------------------------------------------------------------- runs

type fakeFilterRunRepo struct {
	mu       sync.Mutex
	nextID   int64
	runs     map[int64]*filterrun.FilterRun
	finished []filterrun.FinishFilterRun
}

func newFakeFilterRunRepo() *fakeFilterRunRepo {
	return &fakeFilterRunRepo{nextID: 1, runs: map[int64]*filterrun.FilterRun{}}
}

func (f *fakeFilterRunRepo) Create(_ context.Context, status string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	id := f.nextID
	f.nextID++
	f.runs[id] = &filterrun.FilterRun{ID: id, Status: status, StartedAt: time.Now()}
	return id, nil
}

func (f *fakeFilterRunRepo) SetBatch(_ context.Context, id int64, batchID string, postsSubmitted int) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	run := f.runs[id]
	run.BatchID = &batchID
	run.PostsSubmitted = postsSubmitted
	run.Status = filterrun.StatusPolling
	return nil
}

func (f *fakeFilterRunRepo) Finish(_ context.Context, request filterrun.FinishFilterRun) error {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.finished = append(f.finished, request)
	run := f.runs[request.ID]
	run.Status = request.Status
	run.PostsSubmitted = request.PostsSubmitted
	run.PostsSucceeded = request.PostsSucceeded
	run.PostsFailed = request.PostsFailed
	run.EventsFound = request.EventsFound
	run.Error = request.Error
	now := time.Now()
	run.FinishedAt = &now
	return nil
}

func (f *fakeFilterRunRepo) Get(_ context.Context, id int64) (*filterrun.FilterRun, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.runs[id], nil
}

func (f *fakeFilterRunRepo) last() filterrun.FinishFilterRun {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.finished) == 0 {
		return filterrun.FinishFilterRun{}
	}
	return f.finished[len(f.finished)-1]
}

// --------------------------------------------------------------- batch client

type fakeFilterClient struct {
	mu sync.Mutex

	results   []claude.FilterResult
	submitErr error

	// pollsBeforeEnd delays the "ended" answer, so the poll loop is genuinely
	// exercised rather than short-circuited on the first tick.
	pollsBeforeEnd int
	polls          int

	submitted [][]claude.FilterRequest
	// block, when set, holds SubmitFilter until it is closed. Used to keep a run
	// in flight while a second one tries to start.
	block chan struct{}
}

func (f *fakeFilterClient) SubmitFilter(_ context.Context, reqs []claude.FilterRequest) (string, error) {
	f.mu.Lock()
	f.submitted = append(f.submitted, reqs)
	block := f.block
	f.mu.Unlock()

	if block != nil {
		<-block
	}
	if f.submitErr != nil {
		return "", f.submitErr
	}
	return "msgbatch_filter_test", nil
}

func (f *fakeFilterClient) PollFilter(_ context.Context, _ string) (claude.BatchStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.polls++
	return claude.BatchStatus{Ended: f.polls > f.pollsBeforeEnd}, nil
}

func (f *fakeFilterClient) FetchFilterResults(_ context.Context, _ string) ([]claude.FilterResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.results, nil
}

func (f *fakeFilterClient) submitCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.submitted)
}

// ------------------------------------------------------------------- helpers

// newTestService takes the repository interfaces rather than the fakes, so a
// test can swap in a deliberately broken one without a second constructor.
func newTestService(postRepo IgRawPostRepository, runRepo FilterRunRepository, client claude.FilterClient) *Service {
	return NewService(testConfig(), postRepo, runRepo, client)
}

func samplePost(id int64) igrawpost.UnfilteredPost {
	return igrawpost.UnfilteredPost{
		ID:       id,
		PostedAt: time.Date(2026, 8, 20, 10, 0, 0, 0, time.UTC),
		Caption:  fmt.Sprintf("caption for post %d", id),
	}
}
