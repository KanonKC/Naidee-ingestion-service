package walking

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"event/ingestion-service/internal/config"
)

func TestEstimateWalk(t *testing.T) {
	// BACC to BTS National Stadium is about 100 m in a straight line.
	w := EstimateWalk(Point{13.7466, 100.5302}, Point{13.7466, 100.5293})
	if w.Minutes != 2 {
		t.Errorf("want 2 min, got %d (%d m)", w.Minutes, w.Meters)
	}
}

func TestOSRMWalks(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.URL.Path, "/table/v1/foot/100.530200,13.746600;") {
			t.Errorf("unexpected path %s", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"code":"Ok","durations":[[0,361,null]],"distances":[[0,480,null]]}`))
	}))
	defer srv.Close()

	walks, err := NewOSRM(srv.URL+"/").Walks(context.Background(), Point{13.7466, 100.5302}, []Point{{13.75, 100.53}, {13.6, 100.4}})
	if err != nil {
		t.Fatal(err)
	}
	if walks[0].Minutes != 7 || walks[0].Meters != 480 {
		t.Errorf("got %+v", walks[0])
	}
	if walks[1].Minutes < 1000 {
		t.Errorf("unreachable should be huge, got %+v", walks[1])
	}
}

func TestRouterFollowsLiveConfig(t *testing.T) {
	store := config.NewStore(&config.Configurations{})
	router := New(store)
	if router.Name() != "haversine" {
		t.Errorf("router = %s without OSRM_BASE_URL, want haversine", router.Name())
	}
	store.Set(&config.Configurations{Transit: config.TransitConfigurations{OSRMBaseURL: "http://osrm:5000"}})
	if router.Name() != "osrm" {
		t.Errorf("router = %s after OSRM_BASE_URL was set, want osrm", router.Name())
	}
}
