package transit

import (
	"math"
	"sort"

	"event/ingestion-service/internal/providers/overpass"
	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/transit"
)

// transferMaxMeters is how close, in a straight line, two stations on
// different lines must be to count as one interchange. Bangkok's real
// interchanges sit well inside it (Siam 0 m, Asok and Sukhumvit ~100 m,
// Sala Daeng and Si Lom ~150 m, Mo Chit and Chatuchak Park ~200 m, Makkasan
// and Phetchaburi ~300 m), while the closest stations that are not one are
// further apart. A constant on purpose: changing it changes the network every
// later route is planned on, which is not an admin setting.
const transferMaxMeters = 400

// networkLinks turns the parsed network into transit_links rows: one ride
// link per pair of neighbouring stations on a line (from the route order in
// OSM), plus one transfer link per pair of stations on different lines within
// transferMaxMeters of each other. Every pair is listed once; readers treat a
// link as two-way. Distances are straight-line meters.
func networkLinks(network overpass.Network) []transit.UpsertLink {
	type key struct {
		osmID int64
		line  string
	}
	byKey := make(map[key]overpass.Station, len(network.Stations))
	for _, st := range network.Stations {
		byKey[key{st.OSMID, st.Line}] = st
	}

	links := make([]transit.UpsertLink, 0, len(network.Links)+len(network.Stations)/4)
	for _, l := range network.Links {
		from, okFrom := byKey[key{l.FromOSMID, l.Line}]
		to, okTo := byKey[key{l.ToOSMID, l.Line}]
		if !okFrom || !okTo {
			continue
		}
		links = append(links, transit.UpsertLink{
			FromOSMID: from.OSMID, FromLine: from.Line,
			ToOSMID: to.OSMID, ToLine: to.Line,
			Kind:      transit.LinkRide,
			DistanceM: stationMeters(from, to),
		})
	}

	// About 200 stations, so comparing every pair is a few thousand checks.
	stations := append([]overpass.Station(nil), network.Stations...)
	sort.SliceStable(stations, func(i, j int) bool {
		if stations[i].Line != stations[j].Line {
			return stations[i].Line < stations[j].Line
		}
		return stations[i].OSMID < stations[j].OSMID
	})
	for i := range stations {
		for j := i + 1; j < len(stations); j++ {
			a, b := stations[i], stations[j]
			if a.Line == b.Line {
				continue
			}
			meters := stationMeters(a, b)
			if meters > transferMaxMeters {
				continue
			}
			links = append(links, transit.UpsertLink{
				FromOSMID: a.OSMID, FromLine: a.Line,
				ToOSMID: b.OSMID, ToLine: b.Line,
				Kind:      transit.LinkTransfer,
				DistanceM: meters,
			})
		}
	}
	return links
}

func stationMeters(a, b overpass.Station) int {
	return int(math.Round(walking.HaversineMeters(walking.Point{Lat: a.Lat, Lng: a.Lng}, walking.Point{Lat: b.Lat, Lng: b.Lng})))
}
