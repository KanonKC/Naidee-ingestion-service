package transit

import (
	"context"
	"errors"
	"testing"
	"time"

	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/transit"
	"event/ingestion-service/internal/repositories/walkingrun"
)

type fakeWalkingRuns struct {
	router   string
	finished *walkingrun.FinishWalkingRun
}

func (f *fakeWalkingRuns) Create(_ context.Context, router string) (int64, error) {
	f.router = router
	return 1, nil
}
func (f *fakeWalkingRuns) Finish(_ context.Context, r walkingrun.FinishWalkingRun) error {
	f.finished = &r
	return nil
}
func (*fakeWalkingRuns) Get(context.Context, int64) (*walkingrun.WalkingRun, error) { return nil, nil }

// scriptedRouter fails the calls listed in fail, counted from 1.
type scriptedRouter struct {
	fail  map[int]bool
	calls *int
}

func (scriptedRouter) Name() string { return "scripted" }
func (r scriptedRouter) Walks(ctx context.Context, from walking.Point, to []walking.Point) ([]walking.Walk, error) {
	*r.calls++
	if r.fail[*r.calls] {
		return nil, errors.New("osrm down")
	}
	return walking.Haversine{}.Walks(ctx, from, to)
}

// recalculate runs one job over n venues next to a station, two per batch.
// Every venue was matched before, to station 99.
func recalculate(t *testing.T, n int, stations []transit.Station, fail ...int) (*fakeRepo, *fakeWalkingRuns, int) {
	t.Helper()
	repo := &fakeRepo{stations: stations, tagged: map[int64][]transit.VenueStation{}}
	for id := int64(1); id <= int64(n); id++ {
		repo.venues = append(repo.venues, transit.PinnedVenue{ID: id, Lat: 13.7456, Lng: 100.5341})
		repo.tagged[id] = []transit.VenueStation{{StationID: 99}}
	}
	calls := 0
	router := scriptedRouter{fail: map[int]bool{}, calls: &calls}
	for _, call := range fail {
		router.fail[call] = true
	}
	c := cfg()
	c.Transit.VenueBatch = 2
	runs := &fakeWalkingRuns{}
	job := NewRecalculator(NewService(c, repo, &fakeRuns{}, &fakeSource{}, router), runs)

	if _, started, err := job.Trigger(context.Background()); err != nil || !started {
		t.Fatalf("started=%v err=%v", started, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	job.WaitIdle(ctx)
	if runs.finished == nil {
		t.Fatal("run was not closed")
	}
	return repo, runs, calls
}

var siam = []transit.Station{{ID: 9, Lat: 13.7456, Lng: 100.5341}}

func TestRecalculateCoversAlreadyTaggedVenuesAcrossBatches(t *testing.T) {
	for _, n := range []int{0, 4, 5} { // empty, an exact multiple of the batch, and a remainder
		repo, runs, calls := recalculate(t, n, siam)
		if runs.finished.Status != walkingrun.StatusCompleted || runs.finished.VenuesUpdated != n || runs.finished.VenuesWithStation != n || calls != n {
			t.Fatalf("n=%d: got %+v after %d calls", n, runs.finished, calls)
		}
		for id, got := range repo.tagged {
			if len(got) != 1 || got[0].StationID != 9 {
				t.Fatalf("venue %d was not recomputed: %+v", id, got)
			}
		}
		if runs.router != "scripted" {
			t.Fatalf("run should record the method, got %q", runs.router)
		}
	}
}

func TestRecalculateSkipsOneBadVenue(t *testing.T) {
	repo, runs, _ := recalculate(t, 5, siam, 2)
	if runs.finished.Status != walkingrun.StatusPartial || runs.finished.VenuesUpdated != 4 || runs.finished.VenuesFailed != 1 || runs.finished.Error == nil {
		t.Fatalf("got %+v", runs.finished)
	}
	if repo.tagged[2][0].StationID != 99 {
		t.Fatal("the failed venue must keep its previous stations")
	}
}

func TestRecalculateStopsWhenRouterIsDown(t *testing.T) {
	repo, runs, calls := recalculate(t, 10, siam, 2, 3, 4, 5, 6, 7, 8, 9, 10)
	if runs.finished.Status != walkingrun.StatusFailed || calls != 1+maxConsecutiveFailures {
		t.Fatalf("got %+v after %d calls", runs.finished, calls)
	}
	if repo.tagged[10][0].StationID != 99 {
		t.Fatal("unreached venues must keep their previous stations")
	}
}

func TestRecalculateNeedsStations(t *testing.T) {
	repo, runs, _ := recalculate(t, 1, nil)
	if runs.finished.Status != walkingrun.StatusFailed || repo.tagged[1][0].StationID != 99 {
		t.Fatalf("an empty station list must fail the run and change nothing: %+v", runs.finished)
	}
}

func TestRecalculateRunsOneAtATime(t *testing.T) {
	repo := &fakeRepo{stations: siam, venues: []transit.PinnedVenue{{ID: 1, Lat: 13.7456, Lng: 100.5341}}, tagged: map[int64][]transit.VenueStation{}}
	router := pausedRouter{entered: make(chan struct{}), release: make(chan struct{})}
	job := NewRecalculator(NewService(cfg(), repo, &fakeRuns{}, &fakeSource{}, router), &fakeWalkingRuns{})

	first, _, _ := job.Trigger(context.Background())
	<-router.entered
	second, started, err := job.Trigger(context.Background())
	if err != nil || started || second != first {
		t.Fatalf("expected the running job %d, got id=%d started=%v err=%v", first, second, started, err)
	}
	close(router.release)
	job.WaitIdle(context.Background())
}
