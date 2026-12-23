package filter

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/repositories/filterrun"
	"event/ingestion-service/internal/repositories/igrawpost"
)

// Service orchestrates one filter run: pick up the raw posts nobody has judged
// yet, put them through one cheap Claude batch, and write the verdict back to
// ig_raw_posts.is_event.
//
// It exists so processing never pays the full extraction prompt to be told a
// post was an ad. Its whole view of the world is "there are rows in ig_raw_posts
// with is_event IS NULL" — it knows nothing about Instagram, events or venues.
type Service struct {
	src           config.Source
	igRawPostRepo IgRawPostRepository
	filterRunRepo FilterRunRepository
	filterClient  claude.FilterClient
	callLog       CallLogRepository
	logger        *logging.TLogger

	// running guards against a run overlapping the next cron tick, for the same
	// reason processing needs it: a batch can be polled for up to two hours
	// while the cron fires every twenty minutes.
	//
	// This is an in-process flag: it protects a single replica, which is what
	// this service is designed to be.
	running atomic.Bool
	// currentRunID lets the trigger endpoint say *which* run is in the way when
	// it answers 409.
	currentRunID atomic.Int64
	// inFlight is what shutdown waits on, so a run started by the manual
	// trigger still gets to close out its filter_runs row.
	inFlight sync.WaitGroup
}

func NewService(
	cfg config.Source,
	igRawPostRepo IgRawPostRepository,
	filterRunRepo FilterRunRepository,
	filterClient claude.FilterClient,
) *Service {
	return &Service{
		src:           cfg,
		igRawPostRepo: igRawPostRepo,
		filterRunRepo: filterRunRepo,
		filterClient:  filterClient,
		logger:        logging.New(logging.LayerService),
	}
}

// Run executes a full filter pass and blocks until it finishes. An overlapping
// call returns (nil, nil) immediately rather than double-submitting every
// pending post.
func (s *Service) Run(ctx context.Context) (*RunSummary, error) {
	if !s.running.CompareAndSwap(false, true) {
		s.logger.SetContext("service.filter.run", logging.SetContextOptions{Silent: true}).
			Warn(logging.Meta{Message: "filter run skipped, previous run still in progress"})
		return nil, nil
	}
	s.inFlight.Add(1)
	defer func() {
		s.inFlight.Done()
		s.running.Store(false)
	}()

	return s.run(ctx, s.cfg().LLM.FilterPostLimit)
}

// ErrInvalidLimit is returned by TriggerAsync when the caller-supplied limit
// falls outside what a single batch can hold.
var ErrInvalidLimit = errors.New("limit must be between 1 and the Batch API cap")

// TriggerAsync starts a run in the background and reports whether it started,
// along with the id of the relevant run — the new one when it started, the one
// already in flight when it did not.
//
// limit caps how many pending posts this one run submits. Pass 0 to fall back
// to FILTER_POST_LIMIT (the cron's default); any other value must be between 1
// and config.MaxBatchRequests or ErrInvalidLimit is returned before a run row
// is even opened.
//
// ctx must outlive the request — pass the application context, not r.Context(),
// or the run is cancelled the moment the response is written.
func (s *Service) TriggerAsync(ctx context.Context, limit int) (runID int64, started bool, err error) {
	logger := s.logger.SetContext("service.filter.triggerAsync", logging.SetContextOptions{Silent: true})

	if limit == 0 {
		limit = s.cfg().LLM.FilterPostLimit
	} else if limit < 0 || limit > config.MaxBatchRequests {
		return 0, false, ErrInvalidLimit
	}

	if !s.running.CompareAndSwap(false, true) {
		logger.Warn(logging.Meta{Message: "filter run skipped, previous run still in progress"})
		return s.currentRunID.Load(), false, nil
	}

	// The row is opened synchronously so the caller gets a run id it can poll
	// immediately. Doing this inside the goroutine would mean answering 202
	// with a run that does not exist yet.
	runID, err = s.filterRunRepo.Create(ctx, filterrun.StatusSubmitted)
	if err != nil {
		s.running.Store(false)
		logger.Error(logging.Meta{Message: "Failed to open filter run", Error: err})
		return 0, false, err
	}
	s.currentRunID.Store(runID)

	s.inFlight.Add(1)
	go func() {
		defer func() {
			s.inFlight.Done()
			s.running.Store(false)
		}()
		if _, err := s.runWithID(ctx, runID, limit); err != nil {
			logger.Error(logging.Meta{Message: "Manually triggered filter run failed", Error: err})
		}
	}()

	return runID, true, nil
}

// GetRun serves GET /api/v1/admin/filter/runs/{id} straight from filter_runs.
func (s *Service) GetRun(ctx context.Context, id int64) (*filterrun.FilterRun, error) {
	return s.filterRunRepo.Get(ctx, id)
}

// WaitIdle blocks until no run is in progress, or until ctx expires. Shutdown
// uses it so a run in flight gets a chance to close out its filter_runs row
// instead of being left stuck on `polling`.
func (s *Service) WaitIdle(ctx context.Context) {
	idle := make(chan struct{})
	go func() {
		s.inFlight.Wait()
		close(idle)
	}()

	select {
	case <-idle:
	case <-ctx.Done():
	}
}

// run opens the filter_runs row and delegates. Every caller must already hold
// the running flag.
func (s *Service) run(ctx context.Context, limit int) (*RunSummary, error) {
	logger := s.logger.SetContext("service.filter.run", logging.SetContextOptions{Silent: true})

	runID, err := s.filterRunRepo.Create(ctx, filterrun.StatusSubmitted)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to open filter run", Error: err})
		return nil, err
	}
	s.currentRunID.Store(runID)

	return s.runWithID(ctx, runID, limit)
}

// runWithID is the body of a run, against an already-open filter_runs row.
func (s *Service) runWithID(ctx context.Context, runID int64, limit int) (*RunSummary, error) {
	logger := s.logger.SetContext("service.filter.run", logging.SetContextOptions{Silent: true}).With("run_id", runID).With("step", "filter")

	counters := &runCounters{}

	// Housekeeping first: captionless posts can only ever be not-an-event, and
	// settling them in SQL keeps them out of every future scan. A failure here
	// costs nothing but a rescan next time, so it never fails the run.
	if settled, err := s.igRawPostRepo.MarkNotEventForCaptionless(ctx); err != nil {
		logger.Warn(logging.Meta{Message: "Failed to settle captionless posts", Error: err})
	} else if settled > 0 {
		logger.Info(logging.Meta{Message: "captionless posts settled as not event", Data: map[string]any{"posts": settled}})
	}

	posts, err := s.igRawPostRepo.ListUnfiltered(ctx, limit)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to load unfiltered posts", Error: err})
		return s.finishRun(ctx, logger, runID, nil, filterrun.StatusFailed, counters, err), err
	}

	logger.Info(logging.Meta{Message: "filter run started", Data: map[string]any{"posts_pending": len(posts)}})

	// Nothing to do is a completed run, not a failure — and emphatically not a
	// reason to submit an empty batch.
	if len(posts) == 0 {
		logger.Info(logging.Meta{Message: "filter run finished", Data: map[string]any{"status": filterrun.StatusCompleted, "posts_pending": 0}})
		return s.finishRun(ctx, logger, runID, nil, filterrun.StatusCompleted, counters, nil), nil
	}

	requests := make([]claude.FilterRequest, 0, len(posts))
	for _, post := range posts {
		requests = append(requests, claude.FilterRequest{
			RawPostID: post.ID,
			PostedAt:  post.PostedAt,
			Caption:   post.Caption,
		})
	}

	batchID, err := s.filterClient.SubmitFilter(ctx, requests)
	if err != nil {
		// No post got a verdict, so the next run picks up the whole set again.
		// Nothing is lost by failing here.
		logger.Error(logging.Meta{Message: "Failed to submit filter batch", Error: err})
		return s.finishRun(ctx, logger, runID, nil, filterrun.StatusFailed, counters, err), err
	}

	counters.postsSubmitted = len(requests)
	logger.Info(logging.Meta{
		Message: "filter batch submitted",
		Data:    map[string]any{"batch_id": batchID, "requests": len(requests)},
	})

	if err := s.filterRunRepo.SetBatch(ctx, runID, batchID, len(requests)); err != nil {
		// Losing the batch id is bad enough to abort on: without it a timed-out
		// poll leaves no way to find the batch again.
		logger.Error(logging.Meta{Message: "Failed to record filter batch id", Error: err})
		return s.finishRun(ctx, logger, runID, &batchID, filterrun.StatusFailed, counters, err), err
	}

	startedAt := time.Now()
	if err := s.pollUntilEnded(ctx, logger, batchID); err != nil {
		logger.Error(logging.Meta{Message: "filter batch poll failed", Data: map[string]any{"batch_id": batchID}, Error: err})
		return s.finishRun(ctx, logger, runID, &batchID, filterrun.StatusFailed, counters, err), err
	}

	logger.Info(logging.Meta{
		Message: "filter batch completed",
		Data:    map[string]any{"batch_id": batchID, "elapsed": time.Since(startedAt).String()},
	})

	results, err := s.filterClient.FetchFilterResults(ctx, batchID)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to fetch filter batch results", Data: map[string]any{"batch_id": batchID}, Error: err})
		return s.finishRun(ctx, logger, runID, &batchID, filterrun.StatusFailed, counters, err), err
	}

	s.applyResults(ctx, logger, posts, results, counters)
	s.recordCalls(ctx, logger, runID, batchID, posts, results)

	summary := s.finishRun(ctx, logger, runID, &batchID, filterrun.StatusCompleted, counters, nil)
	logger.Info(logging.Meta{
		Message: "filter run finished",
		Data: map[string]any{
			"status":       summary.Status,
			"succeeded":    summary.PostsSucceeded,
			"failed":       summary.PostsFailed,
			"events_found": summary.EventsFound,
		},
	})
	return summary, nil
}

// pollUntilEnded waits for the batch to finish, or gives up.
//
// Giving up does not cancel anything on Anthropic's side — the batch keeps
// running and its results stay fetchable for 29 days. What it does mean is that
// no post from this batch gets a verdict, so the next run resubmits them. That
// costs a second batch but never loses a post.
func (s *Service) pollUntilEnded(ctx context.Context, logger *logging.TLogger, batchID string) error {
	deadline := time.Now().Add(s.cfg().LLM.PollTimeout)

	ticker := time.NewTicker(s.cfg().LLM.PollInterval)
	defer ticker.Stop()

	for {
		status, err := s.filterClient.PollFilter(ctx, batchID)
		if err != nil {
			// A single failed poll is not worth abandoning a batch that may
			// have been running for an hour — keep trying until the deadline.
			logger.Warn(logging.Meta{Message: "filter batch poll attempt failed", Data: map[string]any{"batch_id": batchID}, Error: err})
		} else if status.Ended {
			return nil
		}

		if time.Now().After(deadline) {
			return fmt.Errorf("filter batch %s did not end within %s", batchID, s.cfg().LLM.PollTimeout)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// applyResults writes every verdict to the database.
//
// Results come back unordered, so they are keyed by raw post id. A post that
// gets no result line at all — which a partially delivered batch would produce
// — is counted as failed and left unjudged, so the next run retries it.
func (s *Service) applyResults(
	ctx context.Context,
	logger *logging.TLogger,
	posts []igrawpost.UnfilteredPost,
	results []claude.FilterResult,
	counters *runCounters,
) {
	seen := make(map[int64]bool, len(results))

	for _, result := range results {
		seen[result.RawPostID] = true

		if result.Error != nil {
			// is_event stays NULL, so the next run tries this post again.
			logger.Warn(logging.Meta{
				Message: "filter verdict unusable",
				Data:    map[string]any{"raw_post_id": result.RawPostID},
				Error:   result.Error,
			})
			counters.postsFailed++
			continue
		}

		if err := s.igRawPostRepo.SetIsEvent(ctx, result.RawPostID, result.IsEvent); err != nil {
			logger.Error(logging.Meta{
				Message: "Failed to store filter verdict",
				Data:    map[string]any{"raw_post_id": result.RawPostID, "is_event": result.IsEvent},
				Error:   err,
			})
			counters.postsFailed++
			continue
		}

		counters.postsSucceeded++
		if result.IsEvent {
			counters.eventsFound++
		}
	}

	for _, post := range posts {
		if !seen[post.ID] {
			logger.Warn(logging.Meta{
				Message: "filter batch returned no result for post",
				Data:    map[string]any{"raw_post_id": post.ID},
			})
			counters.postsFailed++
		}
	}
}

// finishRun closes out the filter_runs row and builds the summary.
func (s *Service) finishRun(
	ctx context.Context,
	logger *logging.TLogger,
	runID int64,
	batchID *string,
	status string,
	counters *runCounters,
	runErr error,
) *RunSummary {
	var errMessage *string
	if runErr != nil {
		message := runErr.Error()
		errMessage = &message
	}

	// Detached from cancellation so the status write still lands when the run
	// was cut short by shutdown.
	bookCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
	defer cancel()

	if err := s.filterRunRepo.Finish(bookCtx, filterrun.FinishFilterRun{
		ID:             runID,
		Status:         status,
		PostsSubmitted: counters.postsSubmitted,
		PostsSucceeded: counters.postsSucceeded,
		PostsFailed:    counters.postsFailed,
		EventsFound:    counters.eventsFound,
		Error:          errMessage,
	}); err != nil {
		logger.Error(logging.Meta{Message: "Failed to close filter run", Error: err})
	}

	return &RunSummary{
		RunID:          runID,
		BatchID:        batchID,
		Status:         status,
		PostsSubmitted: counters.postsSubmitted,
		PostsSucceeded: counters.postsSucceeded,
		PostsFailed:    counters.postsFailed,
		EventsFound:    counters.eventsFound,
	}
}

// cfg is the configuration in force right now. Read it at the point of use:
// admin-edited values can change between runs.
func (s *Service) cfg() *config.Configurations { return s.src.Get() }
