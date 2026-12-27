package geocode

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"event/ingestion-service/internal/config"
)

func result(category, kind, province string) searchResult {
	r := searchResult{Lat: "13.7", Lon: "100.5", Category: category, Type: kind}
	r.Address.Province = province
	return r
}

func TestPickPlace(t *testing.T) {
	mall, soi := result("shop", "mall", "TH-10"), result("highway", "residential", "TH-10")
	stop, house := result("highway", "bus_stop", "TH-10"), result("place", "house", "TH-10")
	road, thongLo := result("highway", "secondary", "TH-10"), result("highway", "secondary", "TH-10")
	road.Name, thongLo.Name = "ถนนราชพฤกษ์", "ซอยสุขุมวิท 55"
	for name, c := range map[string]struct {
		in        []searchResult
		kind      string
		precision string
	}{
		"mall":                            {[]searchResult{mall, soi}, "mall", PrecisionBuilding},
		"soi":                             {[]searchResult{soi}, "residential", PrecisionStreet},
		"house number is a wrong match":   {[]searchResult{house, soi}, "residential", PrecisionStreet},
		"bus stop loses to the mall":      {[]searchResult{stop, mall}, "mall", PrecisionBuilding},
		"bus stop alone is approximate":   {[]searchResult{stop}, "bus_stop", PrecisionStreet},
		"main road is too long":           {[]searchResult{road}, "", ""},
		"a soi can be a secondary road":   {[]searchResult{road, thongLo}, "secondary", PrecisionStreet},
		"next province":                   {[]searchResult{result("shop", "mall", "TH-12")}, "", ""},
		"district and station are no pin": {[]searchResult{result("railway", "station", "TH-10"), result("place", "neighbourhood", "TH-10"), result("boundary", "administrative", "TH-10")}, "", ""},
	} {
		got, precision := pickPlace(c.in)
		if c.kind == "" {
			if got != nil {
				t.Errorf("%s: got %+v", name, got)
			}
			continue
		}
		if got == nil || got.Type != c.kind || precision != c.precision {
			t.Errorf("%s: got %+v %s", name, got, precision)
		}
	}
}

func TestFindBangkokPlaceStaysInsideBangkok(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		if query.Get("bounded") != "1" || query.Get("viewbox") == "" || query.Get("addressdetails") != "1" || query.Get("q") != "Siam Paragon" {
			t.Errorf("query %v", query)
		}
		_, _ = w.Write([]byte(`[{"lat":"13.74677","lon":"100.5349","display_name":"Siam Paragon","category":"shop","type":"mall","address":{"ISO3166-2-lvl4":"TH-10"}}]`))
	}))
	defer server.Close()

	finder := New(&config.Configurations{Geocode: config.GeocodeConfigurations{BaseURL: server.URL, UserAgent: "test"}})
	place, err := finder.FindBangkokPlace(context.Background(), "Siam Paragon")
	if err != nil || place == nil || place.Lat != 13.74677 || place.Precision != PrecisionBuilding {
		t.Fatalf("%+v %v", place, err)
	}
}
