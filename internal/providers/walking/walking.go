package walking

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"strings"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
)

const (
	// DetourFactor turns straight-line distance into a rough street distance.
	DetourFactor = 1.3
	// MetersPerMinute is an unhurried walking pace (4.8 km/h).
	MetersPerMinute = 80.0

	earthRadiusMeters = 6371000.0
	requestTimeout    = 15 * time.Second
	maxResponseBytes  = 1 << 20
)

// Point is a lat/lng pair.
type Point struct {
	Lat, Lng float64
}

// Walk is the walking cost from one origin to one destination.
type Walk struct {
	Minutes int
	Meters  int
}

// Router answers "how long is the walk from here to each of these".
// The result has one entry per destination, in order.
type Router interface {
	Walks(ctx context.Context, from Point, to []Point) ([]Walk, error)
	// Name says which engine produced the numbers, for logs.
	Name() string
}

// New picks OSRM when OSRM_BASE_URL is set and the straight-line estimate
// otherwise, so the filter works on day one and gets more accurate once a
// self-hosted OSRM is up. The choice is made per call, so an admin can turn
// OSRM on or off without a restart.
func New(cfg config.Source) Router { return live{src: cfg} }

type live struct{ src config.Source }

func (l live) current() Router {
	if url := l.src.Get().Transit.OSRMBaseURL; url != "" {
		return NewOSRM(url)
	}
	return Haversine{}
}

// Pin fixes a live Router to the engine in force now, for a job that must use
// one method from start to end. Any other Router is already fixed.
func Pin(r Router) Router {
	if l, ok := r.(live); ok {
		return l.current()
	}
	return r
}

func (l live) Name() string { return l.current().Name() }

func (l live) Walks(ctx context.Context, from Point, to []Point) ([]Walk, error) {
	return l.current().Walks(ctx, from, to)
}

// HaversineMeters is the great-circle distance between two points.
func HaversineMeters(a, b Point) float64 {
	toRad := func(d float64) float64 { return d * math.Pi / 180 }
	dLat := toRad(b.Lat - a.Lat)
	dLng := toRad(b.Lng - a.Lng)
	h := math.Sin(dLat/2)*math.Sin(dLat/2) +
		math.Cos(toRad(a.Lat))*math.Cos(toRad(b.Lat))*math.Sin(dLng/2)*math.Sin(dLng/2)
	return 2 * earthRadiusMeters * math.Asin(math.Sqrt(h))
}

// EstimateWalk is the fallback used until OSRM exists: straight line x 1.3 at
// 80 m/min, rounded up to whole minutes. It is optimistic where a canal or a
// highway sits between the venue and the station, which is why OSRM is the
// target for production.
func EstimateWalk(a, b Point) Walk {
	meters := HaversineMeters(a, b) * DetourFactor
	return Walk{Minutes: int(math.Ceil(meters / MetersPerMinute)), Meters: int(math.Round(meters))}
}

// Haversine is the no-dependency Router.
type Haversine struct{}

func (Haversine) Name() string { return "haversine" }

func (Haversine) Walks(_ context.Context, from Point, to []Point) ([]Walk, error) {
	walks := make([]Walk, len(to))
	for i, p := range to {
		walks[i] = EstimateWalk(from, p)
	}
	return walks, nil
}

// OSRM calls a self-hosted OSRM's /table service with the foot profile. One
// request per venue returns the walk to every candidate station at once.
type OSRM struct {
	baseURL string
	client  *http.Client
	logger  *logging.TLogger
}

func NewOSRM(baseURL string) *OSRM {
	return &OSRM{
		baseURL: strings.TrimRight(baseURL, "/"),
		client:  &http.Client{Timeout: requestTimeout},
		logger:  logging.New(logging.LayerProvider),
	}
}

func (o *OSRM) Name() string { return "osrm" }

type tableResponse struct {
	Code      string       `json:"code"`
	Message   string       `json:"message"`
	Durations [][]*float64 `json:"durations"`
	Distances [][]*float64 `json:"distances"`
}

func (o *OSRM) Walks(ctx context.Context, from Point, to []Point) ([]Walk, error) {
	if len(to) == 0 {
		return nil, nil
	}

	coords := make([]string, 0, len(to)+1)
	coords = append(coords, fmt.Sprintf("%.6f,%.6f", from.Lng, from.Lat))
	for _, p := range to {
		coords = append(coords, fmt.Sprintf("%.6f,%.6f", p.Lng, p.Lat))
	}
	endpoint := fmt.Sprintf("%s/table/v1/foot/%s?sources=0&annotations=duration,distance", o.baseURL, strings.Join(coords, ";"))

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("build osrm request: %w", err)
	}
	res, err := o.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("osrm request failed: %w", err)
	}
	defer res.Body.Close()

	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes))
	if err != nil {
		return nil, fmt.Errorf("read osrm response: %w", err)
	}

	var parsed tableResponse
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode osrm response (HTTP %d): %w", res.StatusCode, err)
	}
	if res.StatusCode != http.StatusOK || parsed.Code != "Ok" {
		return nil, fmt.Errorf("osrm responded with HTTP %d, code %q: %s", res.StatusCode, parsed.Code, parsed.Message)
	}
	if len(parsed.Durations) != 1 || len(parsed.Durations[0]) != len(to)+1 {
		return nil, fmt.Errorf("osrm table has unexpected shape")
	}

	walks := make([]Walk, len(to))
	for i := range to {
		duration := parsed.Durations[0][i+1]
		if duration == nil {
			// No walkable path (e.g. across the river with no bridge in range).
			walks[i] = Walk{Minutes: math.MaxInt32, Meters: math.MaxInt32}
			continue
		}
		meters := 0.0
		if len(parsed.Distances) == 1 && len(parsed.Distances[0]) == len(to)+1 && parsed.Distances[0][i+1] != nil {
			meters = *parsed.Distances[0][i+1]
		}
		walks[i] = Walk{Minutes: int(math.Ceil(*duration / 60)), Meters: int(math.Round(meters))}
	}
	return walks, nil
}
