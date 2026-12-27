package transit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/transit"
	"event/ingestion-service/internal/repositories/walkingrun"
)

// maxConsecutiveFailures is when a recalculation decides the router itself is
// down, rather than one venue being unroutable, and gives up.
const maxConsecutiveFailures = 3

// Recalculator recomputes the walk from every venue to its nearest stations on
// demand, whether or not the venue was matched before. That is what turning
// OSRM on, or changing a walking setting, needs: a processing run only ever
// looks at venues that are still waiting.
//
// It is a job of its own: neither the cron schedules nor Run all start it. It
// shares the matching rules and the station lock with Service.
type Recalculator struct {
	transit *Service
	runRepo WalkingRunRepository
	logger  *logging.TLogger

	running      atomic.Bool
	currentRunID atomic.Int64
	inFlight     sync.WaitGroup
}

func NewRecalculator(transit *Service, runRepo WalkingRunRepository) *Recalculator {
	return &Recalculator{transit: transit, runRepo: runRepo, logger: logging.New(logging.LayerService)}
}

// Trigger starts a recalculation in the background and reports whether it
// started, along with the id of the relevant run: the new one, or the one
// already in flight. ctx must outlive the request.
func (r *Recalculator) Trigger(ctx context.Context) (runID int64, started bool, err error) {
	logger := r.logger.SetContext("service.walking.trigger", logging.SetContextOptions{Silent: true})

	if !r.running.CompareAndSwap(false, true) {
		logger.Warn(logging.Meta{Message: "walking recalculation skipped, previous one still in progress"})
		return r.currentRunID.Load(), false, nil
	}

	// Pinned for the whole run, so an admin editing OSRM_BASE_URL halfway
	// cannot leave a run that says one method and used two.
	router := walking.Pin(r.transit.router)
	runID, err = r.runRepo.Create(ctx, router.Name())
	if err != nil {
		r.running.Store(false)
		return 0, false, err
	}
	r.currentRunID.Store(runID)

	r.inFlight.Add(1)
	go func() {
		defer func() {
			r.inFlight.Done()
			r.running.Store(false)
		}()
		r.run(ctx, runID, router)
	}()
	return runID, true, nil
}

// GetRun serves GET /api/v1/admin/walking/runs/{id}.
func (r *Recalculator) GetRun(ctx context.Context, id int64) (*walkingrun.WalkingRun, error) {
	return r.runRepo.Get(ctx, id)
}

// WaitIdle blocks until no recalculation is in progress, or ctx expires.
func (r *Recalculator) WaitIdle(ctx context.Context) {
	idle := make(chan struct{})
	go func() {
		r.inFlight.Wait()
		close(idle)
	}()

	select {
	case <-idle:
	case <-ctx.Done():
	}
}

func (r *Recalculator) run(ctx context.Context, runID int64, router walking.Router) {
	logger := r.logger.SetContext("service.walking.recalculate", logging.SetContextOptions{Silent: true}).With("run_id", runID).With("step", "walking")
	logger.Info(logging.Meta{Message: "walking recalculation started", Data: map[string]any{"router": router.Name()}})

	finish := walkingrun.FinishWalkingRun{ID: runID, Status: walkingrun.StatusCompleted}
	err := r.recalculateAll(ctx, logger, router, &finish)
	switch {
	case err != nil:
		finish.Status = walkingrun.StatusFailed
	case finish.VenuesFailed > 0:
		finish.Status = walkingrun.StatusPartial
		err = fmt.Errorf("%d venues could not be routed and keep their previous walking times, see the log", finish.VenuesFailed)
	}

	data := map[string]any{
		"router":              router.Name(),
		"venues_updated":      finish.VenuesUpdated,
		"venues_failed":       finish.VenuesFailed,
		"venues_with_station": finish.VenuesWithStation,
	}
	if err != nil {
		message := err.Error()
		finish.Error = &message
	}
	if finish.Status == walkingrun.StatusFailed {
		logger.Error(logging.Meta{Message: "walking recalculation stopped, the remaining venues keep their previous walking times", Data: data, Error: err})
	} else {
		logger.Info(logging.Meta{Message: "walking recalculation finished", Data: data})
	}

	// Detached from cancellation so the status write still lands on shutdown.
	bookCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
	defer cancel()
	if err := r.runRepo.Finish(bookCtx, finish); err != nil {
		logger.Error(logging.Meta{Message: "Failed to close walking run", Error: err})
	}
}

// pinned is a table of pins that are matched to stations: venues, or the places
// of the food map. Both count as venues in the run's counters.
type pinned struct {
	kind string
	list func(ctx context.Context, afterID int64, limit int) ([]transit.PinnedVenue, error)
	set  func(ctx context.Context, id int64, stations []transit.VenueStation) error
}

// recalculateAll walks through every pinned venue, then every pinned food place, in
// batches of TRANSIT_VENUE_BATCH. The station lock is taken per batch, so a processing run
// or a station refresh waits for one batch at most, not for the whole job.
func (r *Recalculator) recalculateAll(ctx context.Context, logger *logging.TLogger, router walking.Router, counters *walkingrun.FinishWalkingRun) error {
	repo := r.transit.repo
	consecutive := 0
	for _, pins := range []pinned{
		{"venue", repo.ListPinnedVenues, repo.SetVenueStations},
		{"food_place", repo.ListPinnedFoodPlaces, repo.SetFoodPlaceStations},
	} {
		var afterID int64
		for more := true; more; {
			var err error
			if more, err = r.recalculateBatch(ctx, logger, router, pins, &afterID, &consecutive, counters); err != nil {
				return err
			}
			if more {
				logger.Info(logging.Meta{Message: "batch finished", Data: map[string]any{"venues_updated": counters.VenuesUpdated, "venues_failed": counters.VenuesFailed}})
			}
		}
	}
	return nil
}

func (r *Recalculator) recalculateBatch(
	ctx context.Context,
	logger *logging.TLogger,
	router walking.Router,
	pins pinned,
	afterID *int64,
	consecutive *int,
	counters *walkingrun.FinishWalkingRun,
) (more bool, err error) {
	s := r.transit
	s.stationsMu.Lock()
	defer s.stationsMu.Unlock()

	// Read again for each batch: a refresh may have replaced the list between two.
	stations, err := s.repo.ListStations(ctx)
	if err != nil {
		return false, err
	}
	if len(stations) == 0 {
		return false, errors.New("no stations stored yet, refresh the station list first")
	}

	limit := s.cfg().Transit.VenueBatch
	venues, err := pins.list(ctx, *afterID, limit)
	if err != nil {
		return false, err
	}

	for _, v := range venues {
		*afterID = v.ID
		matches, err := s.nearestStations(ctx, router, walking.Point{Lat: v.Lat, Lng: v.Lng}, stations)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err != nil {
			counters.VenuesFailed++
			*consecutive++
			logger.Warn(logging.Meta{Message: "walking router failed for venue", Data: map[string]any{pins.kind + "_id": v.ID}, Error: err})
			if *consecutive >= maxConsecutiveFailures {
				return false, fmt.Errorf("walking router %s failed %d times in a row: %w", router.Name(), *consecutive, err)
			}
			continue
		}
		*consecutive = 0

		if err := pins.set(ctx, v.ID, matches); err != nil {
			return false, err
		}
		counters.VenuesUpdated++
		if len(matches) > 0 {
			counters.VenuesWithStation++
		}
	}
	return len(venues) == limit, nil
}
