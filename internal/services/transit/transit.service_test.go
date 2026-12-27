package transit

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/overpass"
	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/transit"
)

type fakeRepo struct {
	last     *time.Time
	stations []transit.Station
	venues   []transit.PinnedVenue
	tagged   map[int64][]transit.VenueStation
	replaced int
	links    []transit.UpsertLink

	foodPlaces []transit.PinnedVenue
	foodTagged map[int64][]transit.VenueStation
}

func (f *fakeRepo) ListUntaggedFoodPlaces(_ context.Context, limit int) ([]transit.PinnedVenue, error) {
	var out []transit.PinnedVenue
	for _, p := range f.foodPlaces {
		if _, done := f.foodTagged[p.ID]; !done && len(out) < limit {
			out = append(out, p)
		}
	}
	return out, nil
}
func (f *fakeRepo) ListPinnedFoodPlaces(_ context.Context, afterID int64, limit int) ([]transit.PinnedVenue, error) {
	var out []transit.PinnedVenue
	for _, p := range f.foodPlaces {
		if p.ID > afterID && len(out) < limit {
			out = append(out, p)
		}
	}
	return out, nil
}
func (f *fakeRepo) SetFoodPlaceStations(_ context.Context, id int64, s []transit.VenueStation) error {
	if f.foodTagged == nil {
		f.foodTagged = map[int64][]transit.VenueStation{}
	}
	f.foodTagged[id] = s
	return nil
}

func (f *fakeRepo) LastRefreshedAt(context.Context) (*time.Time, error) { return f.last, nil }
func (f *fakeRepo) ReplaceStations(_ context.Context, rows []transit.UpsertStation, links []transit.UpsertLink) error {
	f.replaced++
	f.links = links
	f.stations = nil
	for i, r := range rows {
		f.stations = append(f.stations, transit.Station{ID: int64(i + 1), Name: r.Name, Line: r.Line, Lat: r.Lat, Lng: r.Lng})
	}
	now := time.Now()
	f.last = &now
	return nil
}
func (f *fakeRepo) ListStations(context.Context) ([]transit.Station, error) { return f.stations, nil }
func (f *fakeRepo) ListUntaggedVenues(_ context.Context, limit int) ([]transit.PinnedVenue, error) {
	var out []transit.PinnedVenue
	for _, v := range f.venues {
		if _, done := f.tagged[v.ID]; !done && len(out) < limit {
			out = append(out, v)
		}
	}
	return out, nil
}
func (f *fakeRepo) ListPinnedVenues(_ context.Context, afterID int64, limit int) ([]transit.PinnedVenue, error) {
	var out []transit.PinnedVenue
	for _, v := range f.venues {
		if v.ID > afterID && len(out) < limit {
			out = append(out, v)
		}
	}
	return out, nil
}
func (f *fakeRepo) SetVenueStations(_ context.Context, id int64, s []transit.VenueStation) error {
	f.tagged[id] = s
	return nil
}

type fakeSource struct {
	stations []overpass.Station
	links    []overpass.Link
	err      error
	calls    int
}

func (f *fakeSource) FetchNetwork(context.Context) (overpass.Network, error) {
	f.calls++
	return overpass.Network{Stations: f.stations, Links: f.links}, f.err
}

type failingRouter struct{}

func (failingRouter) Name() string { return "broken" }
func (failingRouter) Walks(context.Context, walking.Point, []walking.Point) ([]walking.Walk, error) {
	return nil, errors.New("osrm down")
}

func cfg() *config.Configurations {
	return &config.Configurations{Transit: config.TransitConfigurations{
		StationRefreshInterval: 30 * 24 * time.Hour, MaxWalkMin: 30, StationsPerVenue: 3, VenueBatch: 100,
	}}
}

// manyStations builds a line of stations ~110 m apart heading east from Siam.
func manyStations(n int) []overpass.Station {
	out := make([]overpass.Station, n)
	for i := range out {
		out[i] = overpass.Station{OSMID: int64(i + 1), Name: fmt.Sprintf("S%d", i), Line: "BTS Test", Lat: 13.7456, Lng: 100.5341 + float64(i)*0.001}
	}
	return out
}

func TestTagPendingRefreshesAndTags(t *testing.T) {
	repo := &fakeRepo{tagged: map[int64][]transit.VenueStation{}, venues: []transit.PinnedVenue{
		{ID: 1, Lat: 13.7456, Lng: 100.5341}, // on top of S0
		{ID: 2, Lat: 18.79, Lng: 98.98},      // Chiang Mai: nothing in range
	}, foodPlaces: []transit.PinnedVenue{{ID: 1, Lat: 13.7456, Lng: 100.5341}}}
	source := &fakeSource{stations: manyStations(150)}
	svc := NewService(cfg(), repo, &fakeRuns{}, source, walking.Haversine{})

	summary, err := svc.TagPending(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if !summary.StationsRefreshed || repo.replaced != 1 {
		t.Fatalf("expected a refresh on an empty table: %+v", summary)
	}
	if summary.FoodPlacesTagged != 1 || len(repo.foodTagged[1]) == 0 {
		t.Fatalf("the food place next to S0 was not matched: %+v", summary)
	}
	if summary.VenuesTagged != 2 || summary.VenuesNearTransit != 1 {
		t.Fatalf("got %+v", summary)
	}
	got := repo.tagged[1]
	if len(got) != 3 || got[0].WalkMin != 0 || got[0].StationID != 1 {
		t.Fatalf("venue 1 should keep 3 stations, S0 first: %+v", got)
	}
	if tagged, ok := repo.tagged[2]; !ok || len(tagged) != 0 {
		t.Fatalf("far venue should be stamped with no stations: %+v", tagged)
	}

	// Second run: list is fresh, nothing pending.
	if _, err := svc.TagPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if source.calls != 1 {
		t.Errorf("fresh list must not be refetched, got %d calls", source.calls)
	}
}

func TestTagPendingRejectsPartialStationList(t *testing.T) {
	old := time.Now().Add(-60 * 24 * time.Hour)
	repo := &fakeRepo{last: &old, tagged: map[int64][]transit.VenueStation{}}
	repo.stations = []transit.Station{{ID: 9, Lat: 13.7456, Lng: 100.5341}}
	repo.venues = []transit.PinnedVenue{{ID: 1, Lat: 13.7456, Lng: 100.5341}}
	svc := NewService(cfg(), repo, &fakeRuns{}, &fakeSource{stations: manyStations(5)}, walking.Haversine{})

	summary, err := svc.TagPending(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if summary.StationsRefreshed || repo.replaced != 0 {
		t.Fatal("a 5-station answer must not replace the stored list")
	}
	if len(repo.tagged[1]) != 1 || repo.tagged[1][0].StationID != 9 {
		t.Fatalf("tagging should still use the stored list: %+v", repo.tagged)
	}
}

func TestTagPendingLeavesVenuesPendingWhenRouterFails(t *testing.T) {
	now := time.Now()
	repo := &fakeRepo{last: &now, tagged: map[int64][]transit.VenueStation{}}
	repo.stations = []transit.Station{{ID: 9, Lat: 13.7456, Lng: 100.5341}}
	repo.venues = []transit.PinnedVenue{{ID: 1, Lat: 13.7456, Lng: 100.5341}}
	svc := NewService(cfg(), repo, &fakeRuns{}, &fakeSource{}, failingRouter{})

	if _, err := svc.TagPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, ok := repo.tagged[1]; ok {
		t.Fatal("venue must stay untagged so the next run retries it")
	}
}

func TestTagPendingCountsAnInterchangeAsOneStation(t *testing.T) {
	now := time.Now()
	repo := &fakeRepo{last: &now, tagged: map[int64][]transit.VenueStation{}}
	repo.stations = []transit.Station{
		{ID: 1, Name: "Siam", Line: "BTS Sukhumvit Line", Lat: 13.7456, Lng: 100.5341},
		{ID: 2, Name: "Siam", Line: "BTS Silom Line", Lat: 13.7456, Lng: 100.5342},
		{ID: 3, Name: "National Stadium", Line: "BTS Silom Line", Lat: 13.7456, Lng: 100.5361},
		{ID: 4, Name: "Chit Lom", Line: "BTS Sukhumvit Line", Lat: 13.7456, Lng: 100.5381},
		{ID: 5, Name: "Ratchathewi", Line: "BTS Sukhumvit Line", Lat: 13.7456, Lng: 100.5401},
	}
	repo.venues = []transit.PinnedVenue{{ID: 1, Lat: 13.7456, Lng: 100.5341}}
	svc := NewService(cfg(), repo, &fakeRuns{}, &fakeSource{}, walking.Haversine{})

	if _, err := svc.TagPending(context.Background()); err != nil {
		t.Fatal(err)
	}
	var ids []int64
	for _, s := range repo.tagged[1] {
		ids = append(ids, s.StationID)
	}
	if fmt.Sprint(ids) != "[1 2 3 4]" {
		t.Fatalf("want both Siam lines plus the next 2 stations, got %v", ids)
	}
}
