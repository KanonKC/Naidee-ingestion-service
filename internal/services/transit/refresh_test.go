package transit

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"event/ingestion-service/internal/providers/overpass"
	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/transit"
	"event/ingestion-service/internal/repositories/transitrun"
)

type fakeRuns struct {
	mu       sync.Mutex
	created  int64
	finished []transitrun.FinishTransitRun
}

func (f *fakeRuns) Create(context.Context) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created++
	return f.created, nil
}
func (f *fakeRuns) Finish(_ context.Context, r transitrun.FinishTransitRun) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.finished = append(f.finished, r)
	return nil
}
func (f *fakeRuns) Get(context.Context, int64) (*transitrun.TransitRun, error) { return nil, nil }

type blockingSource struct{ release chan struct{} }

func (b blockingSource) FetchNetwork(context.Context) (overpass.Network, error) {
	<-b.release
	return overpass.Network{Stations: manyStations(150)}, nil
}

func waitIdle(t *testing.T, svc *Service) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	svc.WaitIdle(ctx)
	if ctx.Err() != nil {
		t.Fatal("refresh did not finish")
	}
}

func TestTriggerRefreshIgnoresFreshness(t *testing.T) {
	now := time.Now()
	repo, runs := &fakeRepo{last: &now}, &fakeRuns{}
	svc := NewService(cfg(), repo, runs, &fakeSource{stations: manyStations(150)}, walking.Haversine{})

	id, started, err := svc.TriggerRefresh(context.Background())
	if err != nil || !started || id != 1 {
		t.Fatalf("got id=%d started=%v err=%v", id, started, err)
	}
	waitIdle(t, svc)

	if repo.replaced != 1 {
		t.Fatal("a fresh list must still be replaced")
	}
	if len(runs.finished) != 1 || runs.finished[0].Status != transitrun.StatusCompleted || runs.finished[0].StationsFetched != 150 {
		t.Fatalf("got %+v", runs.finished)
	}
}

func TestTriggerRefreshKeepsStoredListOnBadAnswer(t *testing.T) {
	for name, source := range map[string]*fakeSource{
		"partial": {stations: manyStations(minStations - 1)},
		"error":   {err: errors.New("overpass responded with HTTP 504")},
	} {
		t.Run(name, func(t *testing.T) {
			repo, runs := &fakeRepo{stations: []transit.Station{{ID: 9}}}, &fakeRuns{}
			svc := NewService(cfg(), repo, runs, source, walking.Haversine{})
			if _, _, err := svc.TriggerRefresh(context.Background()); err != nil {
				t.Fatal(err)
			}
			waitIdle(t, svc)

			if repo.replaced != 0 {
				t.Fatal("the stored list must be kept")
			}
			got := runs.finished[0]
			if got.Status != transitrun.StatusFailed || got.Error == nil || got.StationsFetched != len(source.stations) {
				t.Fatalf("got %+v", got)
			}
		})
	}
}

func TestTriggerRefreshRunsOneAtATime(t *testing.T) {
	source := blockingSource{release: make(chan struct{})}
	runs := &fakeRuns{}
	svc := NewService(cfg(), &fakeRepo{}, runs, source, walking.Haversine{})

	first, _, _ := svc.TriggerRefresh(context.Background())
	second, started, err := svc.TriggerRefresh(context.Background())
	if err != nil || started || second != first {
		t.Fatalf("expected the running refresh %d, got id=%d started=%v err=%v", first, second, started, err)
	}
	close(source.release)
	waitIdle(t, svc)
	if runs.created != 1 {
		t.Fatalf("expected one run row, got %d", runs.created)
	}
}

// pausedRouter holds a tagging pass open.
type pausedRouter struct{ entered, release chan struct{} }

func (pausedRouter) Name() string { return "paused" }
func (p pausedRouter) Walks(_ context.Context, _ walking.Point, to []walking.Point) ([]walking.Walk, error) {
	close(p.entered)
	<-p.release
	return make([]walking.Walk, len(to)), nil
}

func TestTriggerRefreshWaitsForTaggingPass(t *testing.T) {
	now := time.Now()
	repo := &fakeRepo{last: &now, tagged: map[int64][]transit.VenueStation{},
		stations: []transit.Station{{ID: 9, Lat: 13.7456, Lng: 100.5341}},
		venues:   []transit.PinnedVenue{{ID: 1, Lat: 13.7456, Lng: 100.5341}}}
	router := pausedRouter{entered: make(chan struct{}), release: make(chan struct{})}
	svc := NewService(cfg(), repo, &fakeRuns{}, &fakeSource{stations: manyStations(150)}, router)

	tagged := make(chan struct{})
	go func() {
		defer close(tagged)
		_, _ = svc.TagPending(context.Background())
	}()
	<-router.entered
	if _, _, err := svc.TriggerRefresh(context.Background()); err != nil {
		t.Fatal(err)
	}

	short, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	svc.WaitIdle(short)
	if short.Err() == nil {
		t.Fatal("refresh finished while a tagging pass was still using the old list")
	}

	close(router.release)
	<-tagged
	waitIdle(t, svc)
	if repo.replaced != 1 {
		t.Fatal("refresh should go through once tagging is done")
	}
}
