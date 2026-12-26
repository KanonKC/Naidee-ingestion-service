package processing

import (
	"context"
	"errors"
	"testing"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/providers/geocode"
	"event/ingestion-service/internal/repositories/venue"
)

// normalizeVenueName decides which venue rows are considered the same place, so
// both halves matter: what it unifies, and what it deliberately leaves alone.
func TestNormalizeVenueName(t *testing.T) {
	unified := []struct {
		name string
		raw  []string
	}{
		{"case and padding", []string{"BACC", "bacc", "  BaCC  "}},
		{"collapsed whitespace", []string{"central world", "central   world", "central\tworld"}},
		{"trailing punctuation", []string{"หอศิลป์กรุงเทพ", "หอศิลป์กรุงเทพ.", "หอศิลป์กรุงเทพ !"}},
	}

	for _, group := range unified {
		t.Run(group.name, func(t *testing.T) {
			want := normalizeVenueName(group.raw[0])
			for _, raw := range group.raw[1:] {
				if got := normalizeVenueName(raw); got != want {
					t.Errorf("normalizeVenueName(%q) = %q, want %q", raw, got, want)
				}
			}
		})
	}

	// Names are matched exactly. These two are the same building, and only an
	// alias or their location brings them together — pinning it here so the
	// limitation is a decision, not a surprise.
	if normalizeVenueName("BACC") == normalizeVenueName("หอศิลป์กรุงเทพ") {
		t.Fatal("exact matching must not unify an abbreviation with its full name")
	}
}

// A geocoding outage must cost the venue its pin and nothing else: the venue
// row is still created and the event still gets linked to it.
func TestResolveVenueSurvivesGeocodeFailure(t *testing.T) {
	venueRepo := newFakeVenueRepo()
	geocoder := &fakeGeocoder{err: errors.New("nominatim: HTTP 503")}

	service := newTestService(newFakeIgRawPostRepo(), newFakeEventRepo(), venueRepo, newFakeProcessingRunRepo(), &fakeBatchClient{}, geocoder)
	logger := logging.New(logging.LayerService).SetContext("test", logging.SetContextOptions{Silent: true})

	resolved, err := service.resolveVenue(context.Background(), logger, "BACC", nil)
	if err != nil {
		t.Fatalf("a geocode failure must not fail venue resolution: %v", err)
	}
	if resolved == nil || resolved.venueID == 0 {
		t.Fatal("expected the venue to be created anyway")
	}
	if resolved.geocoded {
		t.Fatal("expected geocoded=false when the lookup failed")
	}
	if venueRepo.creates[0].Lat != nil || venueRepo.creates[0].GeocodedAt != nil {
		t.Fatal("expected the venue to be stored without coordinates")
	}
}

// "Searched, found nothing" is a normal outcome, not an error. The event still
// exists; it just will not have a pin on the map until someone fixes the address.
func TestResolveVenueStoresAVenueWithNoMatch(t *testing.T) {
	venueRepo := newFakeVenueRepo()
	geocoder := &fakeGeocoder{result: nil}

	service := newTestService(newFakeIgRawPostRepo(), newFakeEventRepo(), venueRepo, newFakeProcessingRunRepo(), &fakeBatchClient{}, geocoder)
	logger := logging.New(logging.LayerService).SetContext("test", logging.SetContextOptions{Silent: true})

	resolved, err := service.resolveVenue(context.Background(), logger, "ลานหน้าเซ็นทรัลเวิลด์", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resolved == nil || resolved.venueID == 0 || resolved.geocoded {
		t.Fatalf("expected an ungeocoded venue row, got %+v", resolved)
	}
}

// A location inside an existing venue's radius is that venue: no new row, and
// the name is remembered so the second post costs no geocode call.
func TestResolveVenueMatchesByLocation(t *testing.T) {
	venueRepo := newFakeVenueRepo()
	venueRepo.covering = &venue.Nearby{ID: 114, Name: "Siam Paragon", DistanceM: 85}
	geocoder := &fakeGeocoder{result: &geocode.Coordinates{Lat: 13.7, Lng: 100.5}}
	eventRepo := newFakeEventRepo()
	postRepo := newFakeIgRawPostRepo(samplePost(1), samplePost(2))

	extraction := func(id int64) claude.ExtractionResult {
		return claude.ExtractionResult{
			RawPostID: id, IsEvent: true, Confidence: claude.ConfidenceHigh,
			VenueName: stringPtr("Siam Paragon Cineplex"), VenueNameTH: stringPtr("พารากอน ซีนีเพล็กซ์"),
		}
	}
	batch := &fakeBatchClient{results: []claude.ExtractionResult{extraction(1), extraction(2)}}
	service := newTestService(postRepo, eventRepo, venueRepo, newFakeProcessingRunRepo(), batch, geocoder)

	if _, err := service.Run(context.Background()); err != nil {
		t.Fatalf("run failed: %v", err)
	}

	if len(venueRepo.creates) != 0 {
		t.Fatalf("expected no new venue, got %+v", venueRepo.creates)
	}
	if geocoder.callCount() != 1 {
		t.Fatalf("expected one geocode call for two posts, got %d", geocoder.callCount())
	}
	if len(venueRepo.radii) != 1 || venueRepo.radii[0] != 10 {
		t.Fatalf("expected one lookup with the configured default radius, got %v", venueRepo.radii)
	}
	for _, id := range []int64{1, 2} {
		if eventRepo.venues[id] != 114 {
			t.Errorf("event %d: venue %d, want 114", id, eventRepo.venues[id])
		}
		if detail := eventRepo.details[id]; detail == nil || *detail != "พารากอน ซีนีเพล็กซ์" {
			t.Errorf("event %d: expected the cinema's name to be kept, got %v", id, detail)
		}
	}
}

// Losing the alias costs a repeat geocode call, not the match.
func TestResolveVenueKeepsTheMatchWhenTheAliasFails(t *testing.T) {
	venueRepo := newFakeVenueRepo()
	venueRepo.covering = &venue.Nearby{ID: 7, Name: "TCDC", DistanceM: 0}
	venueRepo.aliasErr = errors.New("connection reset")
	geocoder := &fakeGeocoder{result: &geocode.Coordinates{Lat: 13.7, Lng: 100.5}}

	service := newTestService(newFakeIgRawPostRepo(), newFakeEventRepo(), venueRepo, newFakeProcessingRunRepo(), &fakeBatchClient{}, geocoder)
	logger := logging.New(logging.LayerService).SetContext("test", logging.SetContextOptions{Silent: true})

	resolved, err := service.resolveVenue(context.Background(), logger, "TCDC Bangkok", nil)
	if err != nil || resolved == nil || resolved.venueID != 7 {
		t.Fatalf("expected venue 7, got %+v, %v", resolved, err)
	}
	if len(venueRepo.creates) != 0 {
		t.Fatal("expected no new venue")
	}
}

// Same cases as in Core-Service's venue-merge.test.ts.
func TestPlaceInside(t *testing.T) {
	th := "พารากอน ซีนีเพล็กซ์"
	cases := []struct {
		name     string
		covering venue.Nearby
		request  venue.CreateVenue
		want     *string
	}{
		{"a cinema in a mall", venue.Nearby{Name: "Siam Paragon", DistanceM: 85}, venue.CreateVenue{Name: "Siam Paragon Cineplex", NameTH: &th}, &th},
		{"no Thai name", venue.Nearby{Name: "Samyan Mitrtown", DistanceM: 41}, venue.CreateVenue{Name: "House Samyan"}, stringPtr("House Samyan")},
		{"same spot, another name", venue.Nearby{Name: "Siam Paragon"}, venue.CreateVenue{Name: "Paragon"}, nil},
		{"only spelled differently", venue.Nearby{Name: "Queen Sirikit National Convention Centre", DistanceM: 216}, venue.CreateVenue{Name: "Queen Sirikit National Convention Center"}, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := placeInside(&c.covering, c.request, 10)
			if (got == nil) != (c.want == nil) || (got != nil && *got != *c.want) {
				t.Errorf("got %v, want %v", got, c.want)
			}
		})
	}
}

// A venue name that normalises away to nothing (punctuation only) must not
// create a junk row keyed on the empty string.
func TestResolveVenueIgnoresAnEmptyName(t *testing.T) {
	venueRepo := newFakeVenueRepo()
	geocoder := &fakeGeocoder{result: &geocode.Coordinates{Lat: 1, Lng: 1}}

	service := newTestService(newFakeIgRawPostRepo(), newFakeEventRepo(), venueRepo, newFakeProcessingRunRepo(), &fakeBatchClient{}, geocoder)
	logger := logging.New(logging.LayerService).SetContext("test", logging.SetContextOptions{Silent: true})

	resolved, err := service.resolveVenue(context.Background(), logger, " -- ", nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if resolved != nil {
		t.Fatal("expected no venue row for a name that normalises to nothing")
	}
	if geocoder.callCount() != 0 {
		t.Fatal("expected no geocode call for an empty name")
	}
}

// An event whose venue resolution blows up must still be counted as processed:
// the events row is already written, and retrying the whole extraction to
// recover a venue would cost another model call for nothing.
func TestRunKeepsEventWhenVenueResolutionFails(t *testing.T) {
	postRepo := newFakeIgRawPostRepo(samplePost(1))
	eventRepo := newFakeEventRepo()
	venueRepo := &failingVenueRepo{}

	batch := &fakeBatchClient{
		results: []claude.ExtractionResult{{
			RawPostID:  1,
			IsEvent:    true,
			Confidence: claude.ConfidenceHigh,
			VenueName:  stringPtr("BACC"),
		}},
	}

	service := newTestService(postRepo, eventRepo, venueRepo, newFakeProcessingRunRepo(), batch, &fakeGeocoder{})

	summary, err := service.Run(context.Background())
	if err != nil {
		t.Fatalf("run failed: %v", err)
	}

	if _, ok := eventRepo.get(1); !ok {
		t.Fatal("expected the event row to survive a venue failure")
	}
	if !postRepo.isProcessed(1) {
		t.Fatal("expected the post to still be marked processed")
	}
	if summary.PostsSucceeded != 1 {
		t.Fatalf("expected the post to count as succeeded, got %+v", summary)
	}
}

// failingVenueRepo stands in for a database that is momentarily unreachable.
type failingVenueRepo struct{}

func (f *failingVenueRepo) FindByNormalizedName(context.Context, string) (*venue.Match, error) {
	return nil, errors.New("connection reset")
}

func (f *failingVenueRepo) FindCovering(context.Context, float64, float64, int) (*venue.Nearby, error) {
	return nil, errors.New("connection reset")
}

func (f *failingVenueRepo) CreateAlias(context.Context, venue.CreateAlias) error {
	return errors.New("connection reset")
}

func (f *failingVenueRepo) Create(context.Context, venue.CreateVenue) (int64, error) {
	return 0, errors.New("connection reset")
}
