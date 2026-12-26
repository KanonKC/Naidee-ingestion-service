package overpass

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
)

const (
	// Overpass queries for a whole metro area can take a while on a busy
	// public instance; the query itself asks the server for at most 90s.
	requestTimeout = 120 * time.Second
	// maxResponseBytes caps the payload. The Bangkok rail network is a few
	// hundred kilobytes of JSON; anything near this is a wrong query.
	maxResponseBytes = 32 << 20 // 32 MiB
)

// bangkokBBox covers Bangkok and the vicinity the rail lines reach
// (Nonthaburi, Pathum Thani, Samut Prakan): south,west,north,east.
const bangkokBBox = "13.45,100.25,14.15,100.95"

// stationQuery pulls every urban rail route in the box together with its
// route_master (for a clean line name) and its member nodes (for stations).
//
// subway / light_rail / monorail covers BTS, MRT Blue/Purple, Gold, Yellow and
// Pink. The Airport Rail Link and SRT Red lines are tagged route=train in OSM,
// so they are picked by network instead — which keeps ordinary SRT intercity
// trains out of a "near BTS/MRT" filter.
var stationQuery = fmt.Sprintf(`[out:json][timeout:90];
(
  relation["type"="route"]["route"~"^(subway|light_rail|monorail)$"](%[1]s);
  relation["type"="route"]["route"="train"]["network"~"Airport Rail Link|SRT Red|Red Line|ARL",i](%[1]s);
)->.lines;
.lines out body;
rel(br.lines)["type"="route_master"];
out tags;
node(r.lines);
out body;`, bangkokBBox)

// StationSource is what the transit tagger needs from OpenStreetMap.
type StationSource interface {
	FetchNetwork(ctx context.Context) (Network, error)
}

// Client is the Overpass API client.
type Client struct {
	src    config.Source
	client *http.Client
	logger *logging.TLogger
}

var _ StationSource = (*Client)(nil)

func New(cfg config.Source) *Client {
	return &Client{
		src:    cfg,
		client: &http.Client{Timeout: requestTimeout},
		logger: logging.New(logging.LayerProvider),
	}
}

// FetchNetwork runs the station query and folds the result into one Station
// per line per station name, plus the links between neighbouring stations.
func (c *Client) FetchNetwork(ctx context.Context) (Network, error) {
	logger := c.logger.SetContext("provider.overpass.fetchNetwork", logging.SetContextOptions{Silent: true})

	form := url.Values{}
	form.Set("data", stationQuery)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg().Transit.OverpassURL, strings.NewReader(form.Encode()))
	if err != nil {
		return Network{}, fmt.Errorf("build overpass request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	// Same etiquette as Nominatim: identify ourselves.
	req.Header.Set("User-Agent", c.cfg().Geocode.UserAgent)
	req.Header.Set("Accept", "application/json")

	res, err := c.client.Do(req)
	if err != nil {
		return Network{}, fmt.Errorf("overpass request failed: %w", err)
	}
	defer res.Body.Close()

	body, err := io.ReadAll(io.LimitReader(res.Body, maxResponseBytes))
	if err != nil {
		return Network{}, fmt.Errorf("read overpass response: %w", err)
	}
	if res.StatusCode < 200 || res.StatusCode > 299 {
		logger.Warn(logging.Meta{Message: "overpass request rejected", Data: map[string]any{"status": res.StatusCode}})
		return Network{}, fmt.Errorf("overpass responded with HTTP %d", res.StatusCode)
	}

	return ParseNetwork(body)
}

func (c *Client) cfg() *config.Configurations { return c.src.Get() }
