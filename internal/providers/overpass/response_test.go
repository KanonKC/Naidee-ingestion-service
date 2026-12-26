package overpass

import "testing"

const fixture = `{"elements":[
 {"type":"relation","id":10,"tags":{"type":"route","route":"subway","name":"BTS Sukhumvit Line: Mo Chit => Kheha"},
  "members":[{"type":"node","ref":1,"role":"stop"},{"type":"node","ref":2,"role":"platform"},{"type":"node","ref":3,"role":"stop_entry_only"}]},
 {"type":"relation","id":11,"tags":{"type":"route","route":"subway","name":"BTS Sukhumvit Line: Kheha => Mo Chit"},
  "members":[{"type":"node","ref":4,"role":"stop"},{"type":"node","ref":1,"role":"stop"}]},
 {"type":"relation","id":12,"tags":{"type":"route","route":"subway","name":"สายสีลม","name:en":"BTS Silom Line (westbound)"},
  "members":[{"type":"node","ref":5,"role":"stop"}]},
 {"type":"relation","id":20,"tags":{"type":"route_master","name":"BTS Sukhumvit Line"},
  "members":[{"type":"relation","ref":10,"role":""},{"type":"relation","ref":11,"role":""}]},
 {"type":"node","id":1,"lat":13.7450,"lon":100.5340,"tags":{"name":"สยาม","name:en":"Siam","public_transport":"stop_position"}},
 {"type":"node","id":4,"lat":13.7460,"lon":100.5342,"tags":{"name":"สยาม","name:en":"Siam","railway":"station"}},
 {"type":"node","id":2,"lat":13.7,"lon":100.5,"tags":{"name":"Platform"}},
 {"type":"node","id":3,"lat":13.80,"lon":100.55,"tags":{"name":"Mo Chit"}},
 {"type":"node","id":5,"lat":13.7455,"lon":100.5341,"tags":{"name":"สยาม"}}
]}`

func TestParseStations(t *testing.T) {
	stations, err := ParseStations([]byte(fixture))
	if err != nil {
		t.Fatal(err)
	}
	if len(stations) != 3 {
		t.Fatalf("want 3 stations, got %d: %+v", len(stations), stations)
	}

	byKey := map[string]Station{}
	for _, s := range stations {
		byKey[s.Line+"/"+s.Name] = s
	}

	siam, ok := byKey["BTS Sukhumvit Line/Siam"]
	if !ok {
		t.Fatalf("Siam on Sukhumvit missing: %+v", stations)
	}
	if siam.OSMID != 4 {
		t.Errorf("want the railway=station node id 4, got %d", siam.OSMID)
	}
	if siam.Lat < 13.7454 || siam.Lat > 13.7456 {
		t.Errorf("want averaged lat ~13.7455, got %f", siam.Lat)
	}
	if siam.NameTH == nil || *siam.NameTH != "สยาม" {
		t.Errorf("want Thai name, got %v", siam.NameTH)
	}

	if _, ok := byKey["BTS Sukhumvit Line/Mo Chit"]; !ok {
		t.Error("stop_entry_only member should count as a stop")
	}

	silom, ok := byKey["BTS Silom Line/สยาม"]
	if !ok {
		t.Fatalf("Silom Siam missing (line name from name:en without suffix): %+v", stations)
	}
	if silom.NameTH == nil {
		t.Error("Thai-only name should fill NameTH")
	}
}

func TestParseNetworkLinks(t *testing.T) {
	network, err := ParseNetwork([]byte(fixture))
	if err != nil {
		t.Fatal(err)
	}
	// Route 10 runs Siam (folded to node 4) -> Mo Chit (node 3). Route 11 only
	// lists two Siam nodes, which are one station and so no link.
	if len(network.Links) != 1 {
		t.Fatalf("want 1 link, got %+v", network.Links)
	}
	l := network.Links[0]
	if l.Line != "BTS Sukhumvit Line" {
		t.Errorf("link line = %q", l.Line)
	}
	ends := map[int64]bool{l.FromOSMID: true, l.ToOSMID: true}
	if !ends[4] || !ends[3] {
		t.Errorf("want a link between Siam (4) and Mo Chit (3), got %+v", l)
	}
}

const unnamedFixture = `{"elements":[
 {"type":"relation","id":30,"tags":{"type":"route","route":"subway","name":"BTS Silom Line: National Stadium => Bang Wa"},
  "members":[{"type":"node","ref":1,"role":"stop"},{"type":"node","ref":2,"role":"stop"},{"type":"node","ref":3,"role":"stop"},{"type":"node","ref":4,"role":"stop"}]},
 {"type":"relation","id":31,"tags":{"type":"route","route":"subway","name":"BTS Silom Line: Bang Wa => National Stadium"},
  "members":[{"type":"node","ref":4,"role":"stop"},{"type":"node","ref":3,"role":"stop"},{"type":"node","ref":2,"role":"stop"},{"type":"node","ref":1,"role":"stop"}]},
 {"type":"node","id":1,"lat":13.746,"lon":100.529,"tags":{"name:en":"National Stadium"}},
 {"type":"node","id":2,"lat":13.745,"lon":100.534,"tags":{"name:en":"Siam"}},
 {"type":"node","id":3,"lat":13.739,"lon":100.539,"tags":{"public_transport":"stop_position"}},
 {"type":"node","id":4,"lat":13.728,"lon":100.534,"tags":{"name:en":"Sala Daeng"}}
]}`

func TestParseNetworkSkipsUnnamedStops(t *testing.T) {
	network, err := ParseNetwork([]byte(unnamedFixture))
	if err != nil {
		t.Fatal(err)
	}
	if len(network.Stations) != 3 {
		t.Fatalf("want 3 named stations, got %+v", network.Stations)
	}
	// Both directions describe the same two hops; the unnamed stop between
	// Siam and Sala Daeng joins them into one.
	want := map[[2]int64]bool{{1, 2}: true, {2, 4}: true}
	if len(network.Links) != len(want) {
		t.Fatalf("want %d links, got %+v", len(want), network.Links)
	}
	for _, l := range network.Links {
		a, b := l.FromOSMID, l.ToOSMID
		if a > b {
			a, b = b, a
		}
		if !want[[2]int64{a, b}] {
			t.Errorf("unexpected link %+v", l)
		}
	}
}
