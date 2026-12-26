package transit

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/overpass"
	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/transitrun"
	"event/ingestion-service/internal/runmeta"
	transitservice "event/ingestion-service/internal/services/transit"
)

const testAdminToken = "0123456789abcdef0123456789abcdef"

type stubRuns struct{ meta runmeta.Meta }

func (s *stubRuns) Create(ctx context.Context) (int64, error) {
	s.meta = runmeta.From(ctx)
	return 7, nil
}
func (*stubRuns) Finish(context.Context, transitrun.FinishTransitRun) error { return nil }
func (*stubRuns) Get(_ context.Context, id int64) (*transitrun.TransitRun, error) {
	if id != 7 {
		return nil, nil
	}
	return &transitrun.TransitRun{ID: 7, Status: transitrun.StatusRunning}, nil
}

// blockedSource keeps the refresh open until the test ends.
type blockedSource struct{}

func (blockedSource) FetchNetwork(ctx context.Context) (overpass.Network, error) {
	<-ctx.Done()
	return overpass.Network{}, ctx.Err()
}

func TestTransitRoutes(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := &config.Configurations{Admin: config.AdminConfigurations{APIKey: testAdminToken}}
	runs := &stubRuns{}
	c := NewController(ctx, cfg, transitservice.NewService(cfg, nil, runs, blockedSource{}, walking.Haversine{}))
	mux := http.NewServeMux()
	mux.HandleFunc("POST /trigger", c.TriggerRefresh)
	mux.HandleFunc("GET /runs/{id}", c.GetRun)

	call := func(method, path, key string) (int, map[string]any) {
		req := httptest.NewRequest(method, path, nil)
		req.Header.Set("x-api-key", key)
		req.Header.Set("x-admin-actor", "admin@example.com")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		var body map[string]any
		_ = json.NewDecoder(rec.Body).Decode(&body)
		return rec.Code, body
	}

	// In order: the second authorised trigger meets the first one's run.
	for _, step := range []struct {
		method, path, key string
		status            int
		runID             any
	}{
		{"POST", "/trigger", "wrong", 401, nil},
		{"GET", "/runs/7", "wrong", 401, nil},
		{"POST", "/trigger", testAdminToken, 202, 7.0},
		{"POST", "/trigger", testAdminToken, 409, 7.0},
		{"GET", "/runs/7", testAdminToken, 200, nil},
		{"GET", "/runs/8", testAdminToken, 404, nil},
		{"GET", "/runs/latest", testAdminToken, 400, nil},
	} {
		status, body := call(step.method, step.path, step.key)
		if status != step.status || body["run_id"] != step.runID {
			t.Fatalf("%s %s: got %d %v, want %d run_id=%v", step.method, step.path, status, body, step.status, step.runID)
		}
	}
	if runs.meta.Trigger != runmeta.TriggerManual || runs.meta.TriggeredBy == nil || *runs.meta.TriggeredBy != "admin@example.com" {
		t.Fatalf("run should record who pressed the button: %+v", runs.meta)
	}
}
