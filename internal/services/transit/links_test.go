package transit

import (
	"strconv"
	"testing"

	"event/ingestion-service/internal/providers/overpass"
	"event/ingestion-service/internal/repositories/transit"
)

func TestNetworkLinks(t *testing.T) {
	network := overpass.Network{
		Stations: []overpass.Station{
			{OSMID: 1, Name: "Siam", Line: "BTS Sukhumvit Line", Lat: 13.7456, Lng: 100.5341},
			{OSMID: 2, Name: "Chit Lom", Line: "BTS Sukhumvit Line", Lat: 13.7441, Lng: 100.5430},
			{OSMID: 1, Name: "Siam", Line: "BTS Silom Line", Lat: 13.7456, Lng: 100.5341},
			{OSMID: 3, Name: "Sala Daeng", Line: "BTS Silom Line", Lat: 13.7286, Lng: 100.5343},
			{OSMID: 4, Name: "Si Lom", Line: "MRT Blue Line", Lat: 13.7294, Lng: 100.5361},
			{OSMID: 5, Name: "Sam Yan", Line: "MRT Blue Line", Lat: 13.7323, Lng: 100.5299},
		},
		Links: []overpass.Link{
			{Line: "BTS Sukhumvit Line", FromOSMID: 1, ToOSMID: 2},
			{Line: "BTS Silom Line", FromOSMID: 1, ToOSMID: 3},
			{Line: "MRT Blue Line", FromOSMID: 4, ToOSMID: 5},
			// Points at a station the list does not have: dropped.
			{Line: "MRT Blue Line", FromOSMID: 4, ToOSMID: 99},
		},
	}

	links := networkLinks(network)

	rides, transfers := map[string]transit.UpsertLink{}, map[string]transit.UpsertLink{}
	for _, l := range links {
		name := l.FromLine + "/" + strconv.FormatInt(l.FromOSMID, 10) + "-" + l.ToLine + "/" + strconv.FormatInt(l.ToOSMID, 10)
		switch l.Kind {
		case transit.LinkRide:
			rides[name] = l
		case transit.LinkTransfer:
			transfers[name] = l
		default:
			t.Errorf("unknown kind %q", l.Kind)
		}
	}

	if len(rides) != 3 {
		t.Errorf("want 3 ride links, got %v", rides)
	}
	if r, ok := rides["BTS Sukhumvit Line/1-BTS Sukhumvit Line/2"]; !ok || r.DistanceM < 900 || r.DistanceM > 1100 {
		t.Errorf("Siam to Chit Lom should be a ~970 m ride, got %+v", r)
	}

	// Siam is one interchange (0 m) and Sala Daeng / Si Lom another (~200 m).
	// Sam Yan is ~600 m from Sala Daeng: not a transfer.
	if len(transfers) != 2 {
		t.Fatalf("want 2 transfer links, got %v", transfers)
	}
	if siam, ok := transfers["BTS Silom Line/1-BTS Sukhumvit Line/1"]; !ok || siam.DistanceM != 0 {
		t.Errorf("want a 0 m transfer at Siam, got %v", transfers)
	}
	if _, ok := transfers["BTS Silom Line/3-MRT Blue Line/4"]; !ok {
		t.Errorf("want a transfer between Sala Daeng and Si Lom, got %v", transfers)
	}
}
