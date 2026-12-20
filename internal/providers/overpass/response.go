package overpass

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"unicode"
)

// Station is one station on one line. An interchange such as Siam is two
// Stations (BTS Sukhumvit Line, BTS Silom Line) with the same name.
type Station struct {
	OSMID  int64
	Name   string
	NameTH *string
	Line   string
	Lat    float64
	Lng    float64
}

type response struct {
	Elements []element `json:"elements"`
}

type element struct {
	Type    string            `json:"type"`
	ID      int64             `json:"id"`
	Lat     float64           `json:"lat"`
	Lon     float64           `json:"lon"`
	Tags    map[string]string `json:"tags"`
	Members []member          `json:"members"`
}

type member struct {
	Type string `json:"type"`
	Ref  int64  `json:"ref"`
	Role string `json:"role"`
}

// ParseStations turns an Overpass JSON answer to stationQuery into stations.
//
// Route relations are per direction and list a stop_position per platform
// side, so one real station shows up several times per line. Those are folded
// by (line, station name): the coordinates are averaged, and the OSM id is the
// railway=station node when the route lists one, otherwise the lowest node id
// (stable across refreshes, which is what the (osm_id, line) key needs).
func ParseStations(body []byte) ([]Station, error) {
	var parsed response
	if err := json.Unmarshal(body, &parsed); err != nil {
		return nil, fmt.Errorf("decode overpass response: %w", err)
	}

	nodes := map[int64]element{}
	masterOf := map[int64]string{} // route relation id -> route_master line name
	var routes []element
	for _, el := range parsed.Elements {
		switch {
		case el.Type == "node":
			nodes[el.ID] = el
		case el.Type == "relation" && el.Tags["type"] == "route_master":
			name := lineName(el.Tags)
			for _, m := range el.Members {
				if m.Type == "relation" && name != "" {
					masterOf[m.Ref] = name
				}
			}
		case el.Type == "relation" && el.Tags["type"] == "route":
			routes = append(routes, el)
		}
	}

	type group struct {
		station   Station
		sumLat    float64
		sumLng    float64
		count     int
		isStation bool
		nodeSeen  map[int64]bool
	}
	groups := map[string]*group{}
	var order []string

	for _, route := range routes {
		line := masterOf[route.ID]
		if line == "" {
			line = lineName(route.Tags)
		}
		if line == "" {
			continue
		}

		for _, m := range route.Members {
			if m.Type != "node" || !isStopRole(m.Role) {
				continue
			}
			node, ok := nodes[m.Ref]
			if !ok {
				continue
			}
			name, nameTH := stationNames(node.Tags)
			if name == "" {
				continue
			}

			key := line + "\x00" + normalize(name)
			g, ok := groups[key]
			if !ok {
				g = &group{station: Station{OSMID: node.ID, Name: name, NameTH: nameTH, Line: line}, nodeSeen: map[int64]bool{}}
				groups[key] = g
				order = append(order, key)
			}
			if g.nodeSeen[node.ID] {
				continue // the opposite-direction route lists the same node
			}
			g.nodeSeen[node.ID] = true
			g.sumLat += node.Lat
			g.sumLng += node.Lon
			g.count++

			isStation := node.Tags["railway"] == "station" || node.Tags["public_transport"] == "station"
			switch {
			case isStation && !g.isStation:
				g.isStation = true
				g.station.OSMID = node.ID
			case isStation == g.isStation && node.ID < g.station.OSMID:
				g.station.OSMID = node.ID
			}
			if g.station.NameTH == nil && nameTH != nil {
				g.station.NameTH = nameTH
			}
		}
	}

	stations := make([]Station, 0, len(groups))
	for _, key := range order {
		g := groups[key]
		g.station.Lat = g.sumLat / float64(g.count)
		g.station.Lng = g.sumLng / float64(g.count)
		stations = append(stations, g.station)
	}
	sort.SliceStable(stations, func(i, j int) bool {
		if stations[i].Line != stations[j].Line {
			return stations[i].Line < stations[j].Line
		}
		return stations[i].Name < stations[j].Name
	})
	return stations, nil
}

// isStopRole keeps the members that mark where a train stops. Platforms are
// left out: they are areas or ways far more often than nodes, and every
// station already has a stop.
func isStopRole(role string) bool {
	return role == "stop" || strings.HasPrefix(role, "stop_")
}

// lineName prefers the English name and drops the per-direction suffix that
// route relations carry, e.g. "BTS Sukhumvit Line: Khu Khot => Kheha".
func lineName(tags map[string]string) string {
	name := tags["name:en"]
	if name == "" {
		name = tags["name"]
	}
	if i := strings.IndexAny(name, ":("); i > 0 {
		name = name[:i]
	}
	return strings.TrimSpace(name)
}

// stationNames picks the English display name and, separately, the Thai one.
func stationNames(tags map[string]string) (string, *string) {
	name := strings.TrimSpace(tags["name:en"])
	if name == "" {
		name = strings.TrimSpace(tags["name"])
	}

	var th *string
	if v := strings.TrimSpace(tags["name:th"]); v != "" {
		th = &v
	} else if v := strings.TrimSpace(tags["name"]); hasThai(v) {
		th = &v
	}
	return name, th
}

func hasThai(s string) bool {
	for _, r := range s {
		if unicode.Is(unicode.Thai, r) {
			return true
		}
	}
	return false
}

func normalize(s string) string {
	return strings.Join(strings.Fields(strings.ToLower(s)), " ")
}
