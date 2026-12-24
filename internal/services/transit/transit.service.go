package transit

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/overpass"
	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/transit"
)

// minStations guards the refresh. Bangkok has well over 200 rail stations; an
// Overpass answer far below that is a partial or broken result, and replacing
// the table with it would wipe "near BTS/MRT" off most venues.
const minStations = 100

// candidateFactor widens the straight-line shortlist before the walking
// router is asked, since the closest station as the crow flies is not always
// the shortest walk.
const candidateFactor = 2

// Summary is what one tagging pass reports.
type Summary struct {
	StationsRefreshed bool   `json:"stations_refreshed"`
	StationCount      int    `json:"station_count"`
	VenuesTagged      int    `json:"venues_tagged"`
	VenuesNearTransit int    `json:"venues_with_station"`
	Router            string `json:"router"`
}

// Service matches venues to nearby BTS/MRT stations. It runs as the last step
// of every processing run: new venues have just been geocoded, so this is the
// moment they become taggable.
//
// It also owns the on-demand station refresh (see TriggerRefresh), which is a
// separate job from the processing run. Recalculator builds on it to redo the
// matching for every venue.
type Service struct {
	src     config.Source
	repo    Repository
	runRepo RunRepository
	source  overpass.StationSource
	router  walking.Router
	logger  *logging.TLogger
	nowFunc func() time.Time

	// stationsMu keeps a triggered refresh from replacing the station list in
	// the middle of a tagging pass or a recalculation batch.
	stationsMu sync.Mutex

	// refreshing allows one triggered refresh at a time; currentRunID names it
	// in a 409, and inFlight is what shutdown waits on.
	refreshing   atomic.Bool
	currentRunID atomic.Int64
	inFlight     sync.WaitGroup
}

func NewService(cfg config.Source, repo Repository, runRepo RunRepository, source overpass.StationSource, router walking.Router) *Service {
	return &Service{
		src:     cfg,
		repo:    repo,
		runRepo: runRepo,
		source:  source,
		router:  router,
		logger:  logging.New(logging.LayerService),
		nowFunc: time.Now,
	}
}

// TagPending refreshes the station list when it is older than
// TRANSIT_STATION_REFRESH_INTERVAL, then tags up to TRANSIT_VENUE_BATCH venues
// whose transit_tagged_at is NULL. Because a fresh deploy has every venue at
// NULL, the first runs double as the backfill.
//
// A failed refresh is not fatal: tagging carries on against the stations
// already stored.
func (s *Service) TagPending(ctx context.Context) (*Summary, error) {
	logger := s.logger.SetContext("service.transit.tagPending", logging.SetContextOptions{Silent: true})
	summary := &Summary{Router: s.router.Name()}

	s.stationsMu.Lock()
	defer s.stationsMu.Unlock()

	refreshed, err := s.refreshIfStale(ctx, logger)
	if err != nil {
		logger.Warn(logging.Meta{Message: "station refresh failed, using stored stations", Error: err})
	}
	summary.StationsRefreshed = refreshed

	stations, err := s.repo.ListStations(ctx)
	if err != nil {
		return summary, err
	}
	summary.StationCount = len(stations)
	if len(stations) == 0 {
		logger.Warn(logging.Meta{Message: "no stations stored yet, skipping venue tagging"})
		return summary, nil
	}

	venues, err := s.repo.ListUntaggedVenues(ctx, s.cfg().Transit.VenueBatch)
	if err != nil {
		return summary, err
	}

	for _, v := range venues {
		matches, err := s.nearestStations(ctx, s.router, walking.Point{Lat: v.Lat, Lng: v.Lng}, stations)
		if err != nil {
			// Most likely OSRM is down. Stop here: the venues stay NULL and the
			// next run retries them, rather than storing a worse estimate.
			logger.Warn(logging.Meta{Message: "walking router failed, stopping tagging pass", Data: map[string]any{"venue_id": v.ID}, Error: err})
			break
		}
		if err := s.repo.SetVenueStations(ctx, v.ID, matches); err != nil {
			return summary, err
		}
		summary.VenuesTagged++
		if len(matches) > 0 {
			summary.VenuesNearTransit++
		}
	}

	logger.Info(logging.Meta{Message: "transit tagging finished", Data: map[string]any{
		"stations_refreshed":  summary.StationsRefreshed,
		"stations":            summary.StationCount,
		"venues_tagged":       summary.VenuesTagged,
		"venues_with_station": summary.VenuesNearTransit,
		"router":              summary.Router,
	}})
	return summary, nil
}

func (s *Service) refreshIfStale(ctx context.Context, logger *logging.TLogger) (bool, error) {
	last, err := s.repo.LastRefreshedAt(ctx)
	if err != nil {
		return false, err
	}
	if last != nil && s.nowFunc().Sub(*last) < s.cfg().Transit.StationRefreshInterval {
		return false, nil
	}

	rows, _, err := s.fetchStations(ctx)
	if err != nil {
		return false, err
	}
	if err := s.repo.ReplaceStations(ctx, rows); err != nil {
		return false, err
	}
	logger.Info(logging.Meta{Message: "station list refreshed", Data: map[string]any{"stations": len(rows)}})
	return true, nil
}

// nearestStations returns up to StationsPerVenue stations within MaxWalkMin,
// closest walk first.
func (s *Service) nearestStations(ctx context.Context, router walking.Router, from walking.Point, stations []transit.Station) ([]transit.VenueStation, error) {
	maxWalk := s.cfg().Transit.MaxWalkMin
	// A station further than this in a straight line cannot be walked within
	// maxWalk at the estimate's own pace, so it is never a candidate.
	maxStraight := float64(maxWalk) * walking.MetersPerMinute / walking.DetourFactor * 1.15

	type candidate struct {
		station  transit.Station
		straight float64
	}
	var candidates []candidate
	for _, st := range stations {
		d := walking.HaversineMeters(from, walking.Point{Lat: st.Lat, Lng: st.Lng})
		if d <= maxStraight {
			candidates = append(candidates, candidate{st, d})
		}
	}
	if len(candidates) == 0 {
		return nil, nil
	}
	sort.Slice(candidates, func(i, j int) bool { return candidates[i].straight < candidates[j].straight })
	if limit := s.cfg().Transit.StationsPerVenue * candidateFactor; len(candidates) > limit {
		candidates = candidates[:limit]
	}

	points := make([]walking.Point, len(candidates))
	for i, c := range candidates {
		points[i] = walking.Point{Lat: c.station.Lat, Lng: c.station.Lng}
	}
	walks, err := router.Walks(ctx, from, points)
	if err != nil {
		return nil, err
	}

	matches := make([]transit.VenueStation, 0, len(candidates))
	for i, c := range candidates {
		if walks[i].Minutes > maxWalk {
			continue
		}
		matches = append(matches, transit.VenueStation{StationID: c.station.ID, WalkMin: walks[i].Minutes, DistanceM: walks[i].Meters})
	}
	sort.SliceStable(matches, func(i, j int) bool {
		if matches[i].WalkMin != matches[j].WalkMin {
			return matches[i].WalkMin < matches[j].WalkMin
		}
		return matches[i].DistanceM < matches[j].DistanceM
	})
	if len(matches) > s.cfg().Transit.StationsPerVenue {
		matches = matches[:s.cfg().Transit.StationsPerVenue]
	}
	return matches, nil
}

func (s *Service) cfg() *config.Configurations { return s.src.Get() }
