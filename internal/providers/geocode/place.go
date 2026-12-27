package geocode

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"event/ingestion-service/internal/logging"
)

const (
	// bangkokViewbox is left,top,right,bottom around the province, with a margin.
	bangkokViewbox = "100.32,13.96,100.94,13.49"
	// bangkokISO is Bangkok in ISO 3166-2. The viewbox also covers parts of the
	// provinces around it.
	bangkokISO = "TH-10"
	// placeCandidates is how many answers are looked through for a usable one.
	placeCandidates = "5"
)

// How closely a pin marks the place, stored as food_places.location_precision.
const (
	// PrecisionBuilding is the mall or building itself.
	PrecisionBuilding = "building"
	// PrecisionStreet is somewhere along the soi or street.
	PrecisionStreet = "street"
)

// Place is a pin with how closely it marks what was searched for.
type Place struct {
	Coordinates
	Precision string
}

// PlaceFinder looks up a building, soi or street in Bangkok. A nil result with a
// nil error means there is no such place.
type PlaceFinder interface {
	FindBangkokPlace(ctx context.Context, name string) (*Place, error)
}

var _ PlaceFinder = (*Nominatim)(nil)

// FindBangkokPlace is Geocode for a pin that must not be wrong: it only accepts
// answers in Bangkok, and only ones small enough to stand for the place.
func (p *Nominatim) FindBangkokPlace(ctx context.Context, name string) (*Place, error) {
	logger := p.logger.SetContext("provider.geocode.findBangkokPlace", logging.SetContextOptions{Silent: true})

	query := url.Values{}
	query.Set("q", name)
	query.Set("limit", placeCandidates)
	query.Set("addressdetails", "1")
	query.Set("viewbox", bangkokViewbox)
	query.Set("bounded", "1")

	results, err := p.search(ctx, logger, query)
	if err != nil {
		return nil, err
	}
	best, precision := pickPlace(results)
	if best == nil {
		return nil, nil
	}
	coordinates, err := best.coordinates()
	if err != nil {
		return nil, err
	}
	return &Place{Coordinates: *coordinates, Precision: precision}, nil
}

// pickPlace takes the first answer that can stand for the place. A bus stop or
// pier named after a mall is next to it rather than in it, so one only counts
// when there is nothing better.
func pickPlace(results []searchResult) (*searchResult, string) {
	var stop *searchResult
	for i := range results {
		result := &results[i]
		if result.Address.Province != bangkokISO {
			continue
		}
		switch {
		case result.Type == "house", result.Type == "house_number":
			// "ทองหล่อ 13" finds house number 13 of a soi off Thong Lo.
			continue
		case result.Category == "place", result.Category == "boundary", result.Category == "railway":
			// A whole district, or a station that shares the district's name.
			continue
		case result.Type == "bus_stop", result.Type == "bus_station", result.Type == "ferry_terminal":
			if stop == nil {
				stop = result
			}
		case result.isLongRoad():
			// The answer is a random stretch of it, maybe kilometres from the shop.
			continue
		case result.Category == "highway":
			return result, PrecisionStreet
		default:
			return result, PrecisionBuilding
		}
	}
	return stop, PrecisionStreet
}

// isLongRoad tells a main road, such as ถนนราชพฤกษ์, from the sois and small
// streets a pin can stand for. A few sois, such as Thong Lo, are secondary roads.
func (r searchResult) isLongRoad() bool {
	if r.Category != "highway" {
		return false
	}
	switch r.Type {
	case "motorway", "trunk", "primary":
		return true
	case "secondary":
		return !strings.HasPrefix(r.Name, "ซอย")
	}
	return false
}

func (r searchResult) coordinates() (*Coordinates, error) {
	lat, err := strconv.ParseFloat(r.Lat, 64)
	if err != nil {
		return nil, fmt.Errorf("parse geocode lat %q: %w", r.Lat, err)
	}
	lng, err := strconv.ParseFloat(r.Lon, 64)
	if err != nil {
		return nil, fmt.Errorf("parse geocode lon %q: %w", r.Lon, err)
	}
	return &Coordinates{Lat: lat, Lng: lng, DisplayName: r.DisplayName}, nil
}
