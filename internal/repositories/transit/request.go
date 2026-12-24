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

// PinnedVenue is a venue with coordinates, so it can be matched to stations.
type PinnedVenue struct {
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
