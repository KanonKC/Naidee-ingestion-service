package postimage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/jpeg"
	"image/png"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/repositories/igrawpost"
)

// picture is a real image of the given width, as PNG or JPEG.
func picture(width int, asPNG bool) []byte {
	img := image.NewRGBA(image.Rect(0, 0, width, width*5/4))
	var out bytes.Buffer
	if asPNG {
		png.Encode(&out, img)
	} else {
		jpeg.Encode(&out, img, nil)
	}
	return out.Bytes()
}

type fakeRepo struct {
	mu      sync.Mutex
	posts   []igrawpost.PostImage
	saved   map[int64]string
	checked map[int64]bool
}

func (f *fakeRepo) ListWithoutImage(context.Context, time.Time) ([]igrawpost.PostImage, error) {
	return f.posts, nil
}
func (f *fakeRepo) SetImage(_ context.Context, id int64, url string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.saved[id] = url
	return nil
}
func (f *fakeRepo) MarkImageChecked(_ context.Context, id int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.checked[id] = true
	return nil
}

type fakePager struct {
	pages map[string]*instagram.DiscoveryResult // by cursor
	err   error
	calls int
}

func (f *fakePager) DiscoverMediaPage(_ context.Context, _ string, _ int, after string) (*instagram.DiscoveryResult, error) {
	f.calls++
	if f.err != nil {
		return nil, f.err
	}
	return f.pages[after], nil
}

type fakeStorage struct {
	mu      sync.Mutex
	err     error
	widths  []int
	deleted []string
}

func (f *fakeStorage) Delete(_ context.Context, path string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deleted = append(f.deleted, path)
	return nil
}

func (f *fakeStorage) Upload(_ context.Context, path, _ string, data []byte) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if config, err := jpeg.DecodeConfig(bytes.NewReader(data)); err == nil {
		f.widths = append(f.widths, config.Width)
	}
	return "https://ours/" + path, f.err
}

type fixture struct {
	repo    *fakeRepo
	pager   *fakePager
	storage *fakeStorage
	service *Service
	cdn     string
}

func setup(t *testing.T) *fixture {
	t.Helper()
	cdn := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, ".jpg"):
			w.Write(picture(1080, false))
		case strings.HasSuffix(r.URL.Path, ".mp4"):
			w.Header().Set("Content-Type", "image/jpeg") // a lie the service must see through
			fmt.Fprint(w, "\x00\x00\x00\x18ftypmp42")
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	t.Cleanup(cdn.Close)
	f := &fixture{
		repo:    &fakeRepo{saved: map[int64]string{}, checked: map[int64]bool{}},
		pager:   &fakePager{pages: map[string]*instagram.DiscoveryResult{}},
		storage: &fakeStorage{},
		cdn:     cdn.URL,
	}
	cfg := &config.Configurations{Storage: config.StorageConfigurations{SupabaseURL: "https://x", SupabaseSecretKey: "k"}}
	f.service = NewService(config.NewStore(cfg), f.repo, f.pager, f.storage)
	return f
}

func (f *fixture) link(name string, expiresIn time.Duration) *string {
	link := fmt.Sprintf("%s/%s?oe=%X", f.cdn, name, time.Now().Add(expiresIn).Unix())
	return &link
}

func (f *fixture) run(t *testing.T) *Summary {
	t.Helper()
	summary, err := f.service.KeepPending(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return summary
}

func TestCopiesTheThumbnailOfAReelNotItsVideo(t *testing.T) {
	f := setup(t)
	f.repo.posts = []igrawpost.PostImage{
		{ID: 1, IgMediaID: "m1", MediaType: "VIDEO", MediaURL: f.link("v.mp4", time.Hour), ThumbnailURL: f.link("t.jpg", time.Hour)},
		{ID: 2, IgMediaID: "m2", MediaType: "IMAGE", MediaURL: f.link("p.jpg", time.Hour)},
		{ID: 3, IgMediaID: "m3", MediaType: "IMAGE", MediaURL: f.link("lies.mp4", time.Hour)},
		{ID: 4, IgMediaID: "m4", MediaType: "IMAGE", MediaURL: f.link("gone", time.Hour)},
	}
	summary := f.run(t)
	if f.repo.saved[1] != "https://ours/posts/w800/m1.jpg" || f.repo.saved[2] != "https://ours/posts/w800/m2.jpg" || len(f.repo.saved) != 2 {
		t.Errorf("saved = %v", f.repo.saved)
	}
	if !f.repo.checked[3] || !f.repo.checked[4] || summary.Saved != 2 || summary.Failed != 2 {
		t.Errorf("checked = %v, summary = %+v", f.repo.checked, summary)
	}
}

func TestExpiredLinksAreLookedUpOnlyForUnfinishedEventsOfActiveSources(t *testing.T) {
	f := setup(t)
	posted := time.Now().Add(-60 * 24 * time.Hour)
	old := f.link("old.jpg", -time.Hour)
	f.repo.posts = []igrawpost.PostImage{
		{ID: 1, IgMediaID: "m1", Username: "a", SourceActive: true, MediaType: "VIDEO", ThumbnailURL: old, PostedAt: posted, Unfinished: true},
		{ID: 2, IgMediaID: "deleted", Username: "a", SourceActive: true, MediaType: "IMAGE", MediaURL: old, PostedAt: posted, Unfinished: true},
		{ID: 3, IgMediaID: "m3", Username: "b", SourceActive: true, MediaType: "IMAGE", MediaURL: old, PostedAt: posted},
		{ID: 4, IgMediaID: "m4", Username: "c", MediaType: "IMAGE", MediaURL: old, PostedAt: posted, Unfinished: true},
	}
	f.pager.pages[""] = &instagram.DiscoveryResult{NextCursor: "p2", Media: []instagram.Media{{ID: "new", Timestamp: time.Now()}}}
	f.pager.pages["p2"] = &instagram.DiscoveryResult{NextCursor: "p3", Media: []instagram.Media{
		{ID: "m1", MediaType: "VIDEO", MediaURL: *f.link("v.mp4", time.Hour), ThumbnailURL: *f.link("t.jpg", time.Hour), Timestamp: posted},
	}}
	f.pager.pages["p3"] = &instagram.DiscoveryResult{NextCursor: "p4", Media: []instagram.Media{{ID: "older", Timestamp: posted.Add(-time.Hour)}}}

	f.run(t)
	if len(f.repo.saved) != 1 || f.repo.saved[1] == "" {
		t.Errorf("saved = %v, want only post 1", f.repo.saved)
	}
	if len(f.repo.checked) != 1 || !f.repo.checked[2] {
		t.Errorf("checked = %v, want only the deleted post", f.repo.checked)
	}
	if f.pager.calls != 3 {
		t.Errorf("pager calls = %d, want to stop at the first page older than every wanted post", f.pager.calls)
	}
}

func TestFatalInstagramErrorLeavesPostsPendingAndStillCopiesTheRest(t *testing.T) {
	f := setup(t)
	f.pager.err = &instagram.APIError{Kind: instagram.ErrFatal, Code: 4}
	f.repo.posts = []igrawpost.PostImage{
		{ID: 1, IgMediaID: "m1", Username: "a", SourceActive: true, MediaType: "IMAGE", MediaURL: f.link("x.jpg", -time.Hour), Unfinished: true},
		{ID: 2, IgMediaID: "m2", MediaType: "IMAGE", MediaURL: f.link("p.jpg", time.Hour)},
	}
	summary := f.run(t)
	if summary.LookupErrors["a"] == "" {
		t.Error("the summary must say why the lookup failed")
	}
	if len(f.repo.checked) != 0 || f.repo.saved[2] == "" {
		t.Errorf("checked = %v, saved = %v", f.repo.checked, f.repo.saved)
	}
}

func TestStorageFailureStopsThePass(t *testing.T) {
	f := setup(t)
	f.storage.err = errors.New("invalid key")
	for i := range 40 {
		f.repo.posts = append(f.repo.posts, igrawpost.PostImage{ID: int64(i), IgMediaID: fmt.Sprint(i), MediaType: "IMAGE", MediaURL: f.link("p.jpg", time.Hour)})
	}
	_, err := f.service.KeepPending(context.Background())
	if err == nil || !strings.Contains(err.Error(), "invalid key") {
		t.Fatalf("err = %v", err)
	}
	if len(f.repo.saved) != 0 || len(f.repo.checked) == 0 || len(f.repo.checked) > 2*concurrency {
		t.Errorf("saved %d, set aside %d", len(f.repo.saved), len(f.repo.checked))
	}
}

func TestDoesNothingWithoutStorageSettings(t *testing.T) {
	f := setup(t)
	f.service.src = config.NewStore(&config.Configurations{})
	f.repo.posts = []igrawpost.PostImage{{ID: 1, IgMediaID: "m1", MediaType: "IMAGE", MediaURL: f.link("p.jpg", time.Hour)}}
	f.run(t)
	if len(f.repo.saved)+len(f.repo.checked) != 0 {
		t.Error("touched posts while turned off")
	}
}

func TestFullSizeCopiesAreReplacedAndDeleted(t *testing.T) {
	f := setup(t)
	old := f.cdn + "/storage/v1/object/public/post-images/posts/m1.jpg"
	f.repo.posts = []igrawpost.PostImage{{ID: 1, IgMediaID: "m1", MediaType: "IMAGE", MediaURL: f.link("gone", -time.Hour), ImageURL: &old}}
	f.run(t)
	if f.repo.saved[1] != "https://ours/posts/w800/m1.jpg" || len(f.storage.widths) != 1 || f.storage.widths[0] != maxWidth {
		t.Errorf("saved = %v, widths = %v", f.repo.saved, f.storage.widths)
	}
	if len(f.storage.deleted) != 1 || f.storage.deleted[0] != "posts/m1.jpg" {
		t.Errorf("deleted = %v", f.storage.deleted)
	}
}

func TestNothingIsDeletedForANewCopy(t *testing.T) {
	f := setup(t)
	f.repo.posts = []igrawpost.PostImage{{ID: 1, IgMediaID: "m1", MediaType: "IMAGE", MediaURL: f.link("p.jpg", time.Hour)}}
	f.run(t)
	if len(f.storage.deleted) != 0 {
		t.Errorf("deleted = %v", f.storage.deleted)
	}
	if _, ok := fullSizePath("https://ours/posts/w800/m1.jpg"); ok {
		t.Error("a small copy must never count as full size")
	}
}

func TestShrink(t *testing.T) {
	small := picture(400, false)
	out, err := shrink(small, maxWidth)
	if err != nil || len(out) > len(small) {
		t.Errorf("a small image grew from %d to %d bytes (%v)", len(small), len(out), err)
	}
	out, err = shrink(picture(1000, true), maxWidth) // fully transparent
	if err != nil {
		t.Fatal(err)
	}
	img, err := jpeg.Decode(bytes.NewReader(out))
	if err != nil {
		t.Fatal(err)
	}
	if r, _, _, _ := img.At(10, 10).RGBA(); img.Bounds().Dx() != 800 || img.Bounds().Dy() != 1000 || r < 0xf000 {
		t.Errorf("got %v, red %x; want 800x1000 on white", img.Bounds(), r)
	}
	if _, err := shrink([]byte("\x00\x00\x00\x18ftypmp42"), maxWidth); err == nil {
		t.Error("a video must be refused")
	}
}
