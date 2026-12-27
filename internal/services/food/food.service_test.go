package food

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"testing"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/providers/geocode"
	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/repositories/foodplace"
	"event/ingestion-service/internal/repositories/foodrun"
	"event/ingestion-service/internal/repositories/igrawpost"
	"event/ingestion-service/internal/repositories/igsource"
	"event/ingestion-service/internal/repositories/llmcall"
	"event/ingestion-service/internal/services/postimage"
	"event/ingestion-service/internal/services/transit"
)

// world stands in for the database and every service the job talks to.
type world struct {
	sources []igsource.IgSource
	failed  []string
	synced  int

	media   int // how many posts the account has
	failAt  int // the page request, counted from 1, that fails
	failErr error
	pages   []int

	posts   []igrawpost.UnprocessedPost
	answers map[int64][]claude.FoodShop
	links   map[int64][]int64

	places  []foodplace.UpsertFoodPlace // id is index + 1
	located map[int64]foodplace.SetLocation
	missing []int64

	spots   map[string]*geocode.Place
	geoErr  error
	queries []string

	calls    []llmcall.CreateLLMCall
	finished *foodrun.FinishFoodRun
	tagged   int
}

func (w *world) ListActiveFood(context.Context) ([]igsource.IgSource, error) { return w.sources, nil }
func (w *world) MarkSynced(context.Context, int64) error                     { w.synced++; return nil }
func (w *world) MarkFailed(_ context.Context, r igsource.MarkFailedIgSource) (int, error) {
	w.failed = append(w.failed, r.LastError)
	return 1, nil
}

func (w *world) DiscoverMediaPage(_ context.Context, _ string, limit int, after string) (*instagram.DiscoveryResult, error) {
	w.pages = append(w.pages, limit)
	if len(w.pages) == w.failAt {
		return nil, w.failErr
	}
	start := 0
	_, _ = fmt.Sscan(after, &start)
	page := &instagram.DiscoveryResult{}
	for i := start; i < min(start+limit, w.media); i++ {
		page.Media = append(page.Media, instagram.Media{ID: fmt.Sprint(i)})
	}
	if start+limit < w.media {
		page.NextCursor = fmt.Sprint(start + limit)
	}
	return page, nil
}

type postRepo struct{ *world }

func (postRepo) Upsert(context.Context, igrawpost.UpsertIgRawPost) (bool, error) { return true, nil }
func (p postRepo) ListUnprocessedFood(_ context.Context, limit int) ([]igrawpost.UnprocessedPost, error) {
	return p.posts[:min(limit, len(p.posts))], nil
}

type placeRepo struct{ *world }

func (p placeRepo) Upsert(_ context.Context, place foodplace.UpsertFoodPlace) (int64, bool, error) {
	for i, known := range p.places {
		if known.NameKey == place.NameKey && known.BranchKey == place.BranchKey {
			return int64(i + 1), false, nil
		}
	}
	p.world.places = append(p.world.places, place)
	return int64(len(p.world.places)), true, nil
}
func (p placeRepo) ListBranches(_ context.Context, nameKey string) ([]int64, error) {
	var ids []int64
	for i, place := range p.places {
		if place.NameKey == nameKey && place.BranchKey != "" {
			ids = append(ids, int64(i+1))
		}
	}
	return ids, nil
}
func (p placeRepo) FinishPost(_ context.Context, id int64, places []int64) error {
	p.links[id] = places
	return nil
}
func (p placeRepo) ListPending(context.Context) ([]foodplace.PendingPlace, error) {
	var pending []foodplace.PendingPlace
	for i, place := range p.places {
		if len(place.PlaceQueries) > 0 {
			pending = append(pending, foodplace.PendingPlace{ID: int64(i + 1), Name: place.Name, PlaceQueries: place.PlaceQueries})
		}
	}
	return pending, nil
}
func (p placeRepo) SetLocation(_ context.Context, r foodplace.SetLocation) (int64, error) {
	p.located[r.ID] = r
	return 0, nil
}
func (p placeRepo) SetNotFound(_ context.Context, id int64) error {
	p.missing = append(p.missing, id)
	return nil
}

type runRepo struct{ *world }

func (runRepo) Create(context.Context, int) (int64, error)           { return 1, nil }
func (runRepo) SetBatch(context.Context, int64, string, int) error   { return nil }
func (runRepo) Get(context.Context, int64) (*foodrun.FoodRun, error) { return nil, nil }
func (r runRepo) Finish(_ context.Context, f foodrun.FinishFoodRun) error {
	r.finished = &f
	return nil
}

func (w *world) EnsurePrompt(context.Context, string, string, string) error { return nil }
func (w *world) InsertMany(_ context.Context, calls []llmcall.CreateLLMCall) error {
	w.calls = calls
	return nil
}

func (w *world) SubmitFood(context.Context, []claude.ExtractionRequest) (string, error) {
	return "batch", nil
}
func (w *world) Poll(context.Context, string) (claude.BatchStatus, error) {
	return claude.BatchStatus{Ended: true}, nil
}
func (w *world) FetchFoodResults(context.Context, string) ([]claude.FoodResult, error) {
	var results []claude.FoodResult
	for id, shops := range w.answers {
		results = append(results, claude.FoodResult{RawPostID: id, Shops: shops, Call: claude.CallInfo{ResultType: "succeeded"}})
	}
	return results, nil
}

func (w *world) FindBangkokPlace(_ context.Context, name string) (*geocode.Place, error) {
	w.queries = append(w.queries, name)
	return w.spots[name], w.geoErr
}
func (w *world) TagPending(context.Context) (*transit.Summary, error) { w.tagged++; return nil, nil }
func (w *world) KeepPending(context.Context) (*postimage.Summary, error) {
	return &postimage.Summary{}, nil
}

func newWorld() *world {
	return &world{
		sources: []igsource.IgSource{{ID: 1, Username: "guinhungry"}},
		answers: map[int64][]claude.FoodShop{}, links: map[int64][]int64{},
		located: map[int64]foodplace.SetLocation{}, spots: map[string]*geocode.Place{},
	}
}

func (w *world) post(id int64, shops ...claude.FoodShop) {
	w.posts = append(w.posts, igrawpost.UnprocessedPost{ID: id, Caption: "x"})
	w.answers[id] = shops
}

func (w *world) run(t *testing.T, limit int) foodrun.FinishFoodRun {
	t.Helper()
	retryBaseDelay = time.Millisecond
	cfg := &config.Configurations{LLM: config.LLMConfigurations{PollInterval: time.Millisecond, PollTimeout: time.Second}}
	service := NewService(cfg, w, postRepo{w}, placeRepo{w}, runRepo{w}, w, w, w, w, w, w)
	if _, started, err := service.Trigger(context.Background(), limit); err != nil || !started {
		t.Fatalf("started=%v err=%v", started, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	service.WaitIdle(ctx)
	if w.finished == nil {
		t.Fatal("run was not closed")
	}
	return *w.finished
}

func at(name, branch string, queries ...string) claude.FoodShop {
	return claude.FoodShop{Name: name, Branch: &branch, PlaceQueries: queries}
}

func TestBackfillPagesBackToTheLimit(t *testing.T) {
	w := newWorld()
	w.media = 1000
	if got := w.run(t, 120); got.PostsFetched != 120 || got.Status != foodrun.StatusCompleted {
		t.Fatalf("%+v", got)
	}
	if !reflect.DeepEqual(w.pages, []int{50, 50, 20}) || w.synced != 1 {
		t.Fatalf("pages %v synced %d", w.pages, w.synced)
	}

	w = newWorld()
	w.media = 60 // a shorter account than asked for
	if got := w.run(t, 500); got.PostsFetched != 60 || len(w.pages) != 2 {
		t.Fatalf("%+v pages %v", got, w.pages)
	}
}

func TestFetchFailureStillPinsWhatLanded(t *testing.T) {
	w := newWorld()
	w.media, w.failAt = 1000, 2
	w.failErr = &instagram.APIError{Kind: instagram.ErrFatal, Message: "rate limit"}
	w.post(1, at("GAGA", "Siam Square One", "Siam Square One"))
	w.spots["Siam Square One"] = &geocode.Place{Precision: geocode.PrecisionBuilding}
	got := w.run(t, 500)
	if got.Status != foodrun.StatusPartial || got.Error == nil || got.PostsFetched != 50 || got.PlacesGeocoded != 1 || len(w.failed) != 1 {
		t.Fatalf("%+v failed %v", got, w.failed)
	}

	w = newWorld()
	w.media, w.failAt = 100, 1
	w.failErr = &instagram.APIError{Kind: instagram.ErrTransient, Message: "timeout"}
	if got := w.run(t, 100); got.Status != foodrun.StatusCompleted || got.PostsFetched != 100 {
		t.Fatalf("a transient failure must be retried: %+v", got)
	}
}

func TestShopsWithoutABranch(t *testing.T) {
	w := newWorld()
	// Newest first, so the roundup comes before the post that says where Creamery is.
	w.post(1, claude.FoodShop{Name: "creamery"}, claude.FoodShop{Name: "Yoba Yogurt"}, claude.FoodShop{Name: "Nowhere"})
	w.post(2, at("Creamery", "U-Center", "U-Center"))
	w.post(3, at("Yoba Yogurt", "Siam Paragon", "Siam Paragon"), at("Yoba Yogurt", "The Mall Bangkapi", "The Mall Bangkapi"))
	w.post(4, claude.FoodShop{Name: "YOBA yogurt", AllBranches: true}, claude.FoodShop{Name: "KFC", AllBranches: true})
	w.post(5)
	got := w.run(t, 50)

	id := func(name, branchKey string) int64 {
		return int64(slices.IndexFunc(w.places, func(p foodplace.UpsertFoodPlace) bool { return p.NameKey == name && p.BranchKey == branchKey }) + 1)
	}
	paragon, bangkapi := id("yobayogurt", "siamparagon"), id("yobayogurt", "themallbangkapi")
	want := map[int64][]int64{
		1: {id("creamery", "ucenter"), id("yobayogurt", ""), id("nowhere", "")}, // the only branch; two branches, so an admin decides; unknown
		2: {id("creamery", "ucenter")},
		3: {paragon, bangkapi},
		4: {paragon, bangkapi},
		5: nil,
	}
	if !reflect.DeepEqual(w.links, want) {
		t.Fatalf("links %v, want %v", w.links, want)
	}
	if len(w.places) != 5 || got.PlacesNew != 5 || got.PostsSucceeded != 5 {
		t.Fatalf("%d places, %+v", len(w.places), got)
	}
}

func TestLocateTriesQueriesInOrderAndAsksOnce(t *testing.T) {
	w := newWorld()
	w.post(1, at("A", "Siam Paragon", "Siam Paragon"), at("B", "Siam Paragon", "Siam Paragon"), at("C", "x", "ตึกลึกลับ", "ซอยทองหล่อ 13"), at("D", "y", "ตึกลึกลับ"))
	w.spots["Siam Paragon"] = &geocode.Place{Precision: geocode.PrecisionBuilding}
	w.spots["ซอยทองหล่อ 13"] = &geocode.Place{Precision: geocode.PrecisionStreet}
	got := w.run(t, 50)
	if !reflect.DeepEqual(w.queries, []string{"Siam Paragon", "ตึกลึกลับ", "ซอยทองหล่อ 13"}) {
		t.Fatalf("asked %v", w.queries)
	}
	if got.PlacesGeocoded != 3 || got.PlacesNotFound != 1 || w.located[3].Precision != geocode.PrecisionStreet || !reflect.DeepEqual(w.missing, []int64{4}) {
		t.Fatalf("%+v located %v missing %v", got, w.located, w.missing)
	}
}

func TestGeocoderDownStopsWithoutGivingUpOnPlaces(t *testing.T) {
	w := newWorld()
	for i := int64(1); i <= 5; i++ {
		w.post(i, at(fmt.Sprint("shop", i), "x", fmt.Sprint("q", i)))
	}
	w.geoErr = errors.New("503")
	got := w.run(t, 50)
	if got.Status != foodrun.StatusFailed || len(w.queries) != maxGeocodeFailures || len(w.missing) != 0 || got.PostsSucceeded != 5 {
		t.Fatalf("%+v asked %d missing %v", got, len(w.queries), w.missing)
	}
}

func TestPostWithoutAResultStaysPending(t *testing.T) {
	w := newWorld()
	w.post(1)
	w.post(2)
	delete(w.answers, 2)
	got := w.run(t, 50)
	if _, done := w.links[2]; done || got.PostsFailed != 1 || got.PostsSucceeded != 1 {
		t.Fatalf("%+v links %v", got, w.links)
	}
	if len(w.calls) != 2 || w.calls[1].Result != llmcall.ResultMissing {
		t.Fatalf("calls %+v", w.calls)
	}
}

func TestLimitsAndMissingSource(t *testing.T) {
	w := newWorld()
	w.sources = nil
	if got := w.run(t, 50); got.Status != foodrun.StatusFailed || got.Error == nil {
		t.Fatalf("%+v", got)
	}
	service := &Service{logger: NewService(nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil).logger}
	for _, limit := range []int{-1, MaxPostLimit + 1} {
		if _, _, err := service.Trigger(context.Background(), limit); !errors.Is(err, ErrInvalidLimit) {
			t.Fatalf("limit %d: %v", limit, err)
		}
	}
}
