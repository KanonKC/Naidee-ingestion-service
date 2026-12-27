// Package food builds the food map: it reads the posts of a food source far back,
// asks Claude which shops each one is about, and pins them.
//
// It is one job from start to end, apart from the event pipeline. A post there is
// one event at most, and a venue takes in everything inside its radius, while here
// a post can list many shops and every shop in a mall is a place of its own.
package food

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
	"event/ingestion-service/internal/providers/geocode"
	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/repositories/foodrun"
	"event/ingestion-service/internal/repositories/igrawpost"
	"event/ingestion-service/internal/repositories/igsource"
)

const (
	// DefaultPostLimit is how far back a run looks when the trigger does not say:
	// one page, enough to pick up what is new.
	DefaultPostLimit = 50
	// MaxPostLimit bounds one run, and with it what a mistyped limit can cost.
	MaxPostLimit = 5000

	pageSize   = 50
	maxRetries = 3

	// maxGeocodeFailures in a row mean the geocoder is down, not that one place is odd.
	maxGeocodeFailures = 3
	// maxImagePasses covers a backfill: one pass copies a few hundred images.
	maxImagePasses = 20

	bookkeepingTimeout = 10 * time.Second
)

// retryBaseDelay doubles per retry. A var so tests can shorten it.
var retryBaseDelay = time.Second

// ErrInvalidLimit is returned for a limit no run accepts.
var ErrInvalidLimit = fmt.Errorf("limit must be between 1 and %d", MaxPostLimit)

// errNoSource is written to a run that had nothing to read from.
var errNoSource = errors.New("no active food source: add the page in IG Sources with kind food")

type Service struct {
	src     config.Source
	sources SourceRepository
	posts   PostRepository
	places  PlaceRepository
	runs    RunRepository
	callLog CallLogRepository
	pager   MediaPager
	model   claude.FoodClient
	finder  geocode.PlaceFinder
	tagger  TransitTagger
	images  ImageKeeper
	logger  *logging.TLogger

	running      atomic.Bool
	currentRunID atomic.Int64
	inFlight     sync.WaitGroup
}

func NewService(
	cfg config.Source,
	sources SourceRepository,
	posts PostRepository,
	places PlaceRepository,
	runs RunRepository,
	callLog CallLogRepository,
	pager MediaPager,
	model claude.FoodClient,
	finder geocode.PlaceFinder,
	tagger TransitTagger,
	images ImageKeeper,
) *Service {
	return &Service{
		src: cfg, sources: sources, posts: posts, places: places, runs: runs, callLog: callLog,
		pager: pager, model: model, finder: finder, tagger: tagger, images: images,
		logger: logging.New(logging.LayerService),
	}
}

// Trigger starts a run in the background and reports whether it started, along
// with the id of the relevant run: the new one, or the one already in flight.
//
// limit is how many of each source's latest posts to cover, 0 for
// DefaultPostLimit. ctx must outlive the request.
func (s *Service) Trigger(ctx context.Context, limit int) (runID int64, started bool, err error) {
	logger := s.logger.SetContext("service.food.trigger", logging.SetContextOptions{Silent: true})

	if limit == 0 {
		limit = DefaultPostLimit
	}
	if limit < 0 || limit > MaxPostLimit {
		return 0, false, ErrInvalidLimit
	}
	if !s.running.CompareAndSwap(false, true) {
		logger.Warn(logging.Meta{Message: "food run skipped, previous one still in progress"})
		return s.currentRunID.Load(), false, nil
	}

	runID, err = s.runs.Create(ctx, limit)
	if err != nil {
		s.running.Store(false)
		return 0, false, err
	}
	s.currentRunID.Store(runID)

	s.inFlight.Add(1)
	go func() {
		defer func() {
			s.running.Store(false)
			s.inFlight.Done()
		}()
		s.run(ctx, runID, limit)
	}()
	return runID, true, nil
}

// GetRun serves GET /api/v1/admin/food/runs/{id}.
func (s *Service) GetRun(ctx context.Context, id int64) (*foodrun.FoodRun, error) {
	return s.runs.Get(ctx, id)
}

// WaitIdle blocks until no run is in progress, or ctx expires.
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

func (s *Service) run(ctx context.Context, runID int64, limit int) {
	logger := s.logger.SetContext("service.food.run", logging.SetContextOptions{Silent: true}).With("run_id", runID).With("step", "food")
	logger.Info(logging.Meta{Message: "food run started", Data: map[string]any{"post_limit": limit}})

	finish := foodrun.FinishFoodRun{ID: runID, Status: foodrun.StatusCompleted}
	fetchErr, err := s.work(ctx, logger, runID, limit, &finish.Counters)
	switch {
	case err != nil:
		finish.Status = foodrun.StatusFailed
	case fetchErr != nil:
		finish.Status = foodrun.StatusPartial
		err = fetchErr
	}

	meta := logging.Meta{Message: "food run finished", Data: map[string]any{"status": finish.Status, "counters": finish.Counters}, Error: err}
	if err != nil {
		message := err.Error()
		finish.Error = &message
	}
	if finish.Status == foodrun.StatusFailed {
		logger.Error(meta)
	} else {
		logger.Info(meta)
	}

	// Detached from cancellation so the status write still lands on shutdown.
	bookCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
	defer cancel()
	if err := s.runs.Finish(bookCtx, finish); err != nil {
		logger.Error(logging.Meta{Message: "Failed to close food run", Error: err})
	}
}

// work goes through the stages. Each one picks up whatever is pending, so what an
// interrupted run left behind is finished by the next.
//
// fetchErr is Instagram giving up partway: the posts that did land are still
// worth pinning. err is a failure the run cannot go on from.
func (s *Service) work(ctx context.Context, logger *logging.TLogger, runID int64, limit int, counters *foodrun.Counters) (fetchErr, err error) {
	sources, err := s.sources.ListActiveFood(ctx)
	if err != nil {
		return nil, err
	}
	if len(sources) == 0 {
		return nil, errNoSource
	}

	for _, source := range sources {
		if err := s.fetchSource(ctx, logger, source, limit, counters); err != nil {
			fetchErr = errors.Join(fetchErr, fmt.Errorf("fetch @%s: %w", source.Username, err))
		}
	}
	if ctx.Err() != nil {
		return fetchErr, ctx.Err()
	}

	extractErr := s.extract(ctx, logger, runID, limit, counters)
	// Places an earlier run could not geocode are still worth a try.
	if err := s.locate(ctx, logger, counters); err != nil {
		return fetchErr, errors.Join(extractErr, err)
	}

	if _, err := s.tagger.TagPending(ctx); err != nil {
		logger.Warn(logging.Meta{Message: "transit tagging failed", Error: err})
	}
	s.keepImages(ctx, logger)
	return fetchErr, errors.Join(extractErr, ctx.Err())
}

// fetchSource pages back through an account and lands its latest posts, up to limit.
func (s *Service) fetchSource(ctx context.Context, logger *logging.TLogger, source igsource.IgSource, limit int, counters *foodrun.Counters) error {
	fetched, added, cursor := 0, 0, ""
	var err error
	for fetched < limit {
		var page *instagram.DiscoveryResult
		if page, err = s.discover(ctx, source.Username, min(pageSize, limit-fetched), cursor); err != nil {
			break
		}
		for _, media := range page.Media {
			var inserted bool
			if inserted, err = s.posts.Upsert(ctx, toRawPost(source.ID, media)); err != nil {
				break
			}
			if inserted {
				added++
			}
			fetched++
		}
		// A page can come back short of media that failed to parse, so only a
		// missing cursor or an empty page is the end of the account.
		if err != nil || page.NextCursor == "" || len(page.Media) == 0 {
			break
		}
		cursor = page.NextCursor
	}
	counters.PostsFetched += fetched
	counters.PostsNew += added

	bookCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
	defer cancel()
	data := map[string]any{"username": source.Username, "fetched": fetched, "new": added}
	if err != nil {
		logger.Error(logging.Meta{Message: "source failed", Data: data, Error: err})
		if ctx.Err() == nil {
			if _, markErr := s.sources.MarkFailed(bookCtx, igsource.MarkFailedIgSource{ID: source.ID, LastError: err.Error()}); markErr != nil {
				logger.Warn(logging.Meta{Message: "Failed to record source failure", Data: data, Error: markErr})
			}
		}
		return err
	}
	logger.Info(logging.Meta{Message: "source fetched", Data: data})
	if err := s.sources.MarkSynced(bookCtx, source.ID); err != nil {
		logger.Warn(logging.Meta{Message: "Failed to mark source synced", Data: data, Error: err})
	}
	return nil
}

// discover fetches one page, retrying what may pass by itself.
func (s *Service) discover(ctx context.Context, username string, limit int, cursor string) (*instagram.DiscoveryResult, error) {
	for attempt := 0; ; attempt++ {
		page, err := s.pager.DiscoverMediaPage(ctx, username, limit, cursor)
		if err == nil {
			return page, nil
		}
		var apiErr *instagram.APIError
		if !errors.As(err, &apiErr) || apiErr.Kind != instagram.ErrTransient || attempt == maxRetries {
			return nil, err
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(retryBaseDelay << attempt):
		}
	}
}

func toRawPost(sourceID int64, media instagram.Media) igrawpost.UpsertIgRawPost {
	return igrawpost.UpsertIgRawPost{
		SourceID:     sourceID,
		IgMediaID:    media.ID,
		Permalink:    media.Permalink,
		Caption:      optional(media.Caption),
		MediaType:    media.MediaType,
		MediaURL:     optional(media.MediaURL),
		ThumbnailURL: optional(media.ThumbnailURL),
		PostedAt:     media.Timestamp,
		RawPayload:   media.Raw,
	}
}

func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// keepImages copies the pictures of the new posts while the links just fetched
// still work. Never fails the run: what is left is retried by every later one.
func (s *Service) keepImages(ctx context.Context, logger *logging.TLogger) {
	saved, failed := 0, 0
	for pass := 0; pass < maxImagePasses; pass++ {
		summary, err := s.images.KeepPending(ctx)
		if summary != nil {
			saved += summary.Saved
			failed += summary.Failed
			if len(summary.LookupErrors) > 0 {
				logger.Warn(logging.Meta{Message: "could not look up fresh image links", Data: map[string]any{"accounts": summary.LookupErrors}})
			}
		}
		if err != nil {
			logger.Warn(logging.Meta{Message: "keeping post images failed", Error: err})
			break
		}
		if summary == nil || summary.Saved == 0 {
			break
		}
	}
	if saved > 0 || failed > 0 {
		logger.Info(logging.Meta{Message: "post images kept", Data: map[string]any{"saved": saved, "failed": failed}})
	}
}

// cfg is the configuration in force right now.
func (s *Service) cfg() *config.Configurations { return s.src.Get() }
