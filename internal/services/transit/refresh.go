package transit

import (
	"context"
	"fmt"
	"time"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/repositories/transit"
	"event/ingestion-service/internal/repositories/transitrun"
)

// bookkeepingTimeout bounds the write that closes a run row on shutdown.
const bookkeepingTimeout = 10 * time.Second

// TriggerRefresh pulls the station list again in the background no matter how
// fresh the stored one is, and reports whether it started, along with the id
// of the relevant run: the new one, or the one already in flight.
//
// This is a job of its own: neither the cron schedules nor Run all start it.
// It only replaces the list. The venues it queues for re-matching are tagged by
// the processing runs that follow, and keep their current stations until then.
//
// ctx must outlive the request.
func (s *Service) TriggerRefresh(ctx context.Context) (runID int64, started bool, err error) {
	logger := s.logger.SetContext("service.transit.triggerRefresh", logging.SetContextOptions{Silent: true})

	if !s.refreshing.CompareAndSwap(false, true) {
		logger.Warn(logging.Meta{Message: "station refresh skipped, previous refresh still in progress"})
		return s.currentRunID.Load(), false, nil
	}

	runID, err = s.runRepo.Create(ctx)
	if err != nil {
		s.refreshing.Store(false)
		return 0, false, err
	}
	s.currentRunID.Store(runID)

	s.inFlight.Add(1)
	go func() {
		defer func() {
			s.inFlight.Done()
			s.refreshing.Store(false)
		}()
		s.refreshWithID(ctx, runID)
	}()
	return runID, true, nil
}

// GetRun serves GET /api/v1/admin/transit/runs/{id}.
func (s *Service) GetRun(ctx context.Context, id int64) (*transitrun.TransitRun, error) {
	return s.runRepo.Get(ctx, id)
}

// WaitIdle blocks until no triggered refresh is in progress, or ctx expires.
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

func (s *Service) refreshWithID(ctx context.Context, runID int64) {
	logger := s.logger.SetContext("service.transit.refresh", logging.SetContextOptions{Silent: true}).With("run_id", runID).With("step", "transit")
	logger.Info(logging.Meta{Message: "station refresh started"})

	finish := transitrun.FinishTransitRun{ID: runID, Status: transitrun.StatusCompleted}
	rows, links, fetched, err := s.fetchStations(ctx)
	finish.StationsFetched = fetched
	if err == nil {
		logger.Info(logging.Meta{Message: "stations fetched", Data: map[string]any{"stations": fetched, "links": len(links)}})
		// Not while a tagging pass is going: it would stamp venues as matched
		// against the list this is about to replace.
		s.stationsMu.Lock()
		err = s.repo.ReplaceStations(ctx, rows, links)
		s.stationsMu.Unlock()
	}
	if err != nil {
		message := err.Error()
		finish.Status, finish.Error = transitrun.StatusFailed, &message
		logger.Error(logging.Meta{Message: "station refresh failed, keeping the stored stations", Error: err})
	} else {
		logger.Info(logging.Meta{Message: "station list refreshed, venues queued for re-matching in the next processing runs", Data: map[string]any{"stations": len(rows)}})
	}

	// Detached from cancellation so the status write still lands on shutdown.
	bookCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
	defer cancel()
	if err := s.runRepo.Finish(bookCtx, finish); err != nil {
		logger.Error(logging.Meta{Message: "Failed to close transit run", Error: err})
	}
}

// fetchStations pulls the network from Overpass and refuses an answer too
// small to be the whole network. The count is returned even then, for the run
// row. Alongside the stations come the links between them (see networkLinks).
func (s *Service) fetchStations(ctx context.Context) ([]transit.UpsertStation, []transit.UpsertLink, int, error) {
	network, err := s.source.FetchNetwork(ctx)
	if err != nil {
		return nil, nil, 0, err
	}
	fetched := network.Stations
	if len(fetched) < minStations {
		return nil, nil, len(fetched), fmt.Errorf("overpass returned only %d stations (want at least %d), keeping the stored list", len(fetched), minStations)
	}

	rows := make([]transit.UpsertStation, 0, len(fetched))
	for _, st := range fetched {
		rows = append(rows, transit.UpsertStation{
			OSMID: st.OSMID, Name: st.Name, NameTH: st.NameTH, Line: st.Line, Lat: st.Lat, Lng: st.Lng,
		})
	}
	return rows, networkLinks(network), len(fetched), nil
}
