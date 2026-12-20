package transit

// Station is a row of transit_stations.
type Station struct {
	ID   int64
	Name string
	Line string
	Lat  float64
	Lng  float64
}

// UpsertStation is one station from OpenStreetMap, keyed on (osm_id, line).
type UpsertStation struct {
	OSMID  int64
	Name   string
	NameTH *string
	Line   string
	Lat    float64
	Lng    float64
}

// UntaggedVenue is a venue with a pin that still owes a station-matching pass.
type UntaggedVenue struct {
	ID  int64
	Lat float64
	Lng float64
}

// VenueStation is one row of venue_transit.
type VenueStation struct {
	StationID int64
	WalkMin   int
	DistanceM int
}
