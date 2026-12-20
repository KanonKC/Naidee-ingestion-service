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
