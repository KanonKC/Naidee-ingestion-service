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

// Link kinds stored in transit_links.kind.
const (
	// LinkRide joins two neighbouring stations on one line.
	LinkRide = "ride"
	// LinkTransfer joins two stations on different lines close enough to
	// change trains on foot, such as Siam (Sukhumvit) and Siam (Silom), or
	// Sala Daeng (BTS) and Si Lom (MRT).
	LinkTransfer = "transfer"
)

// UpsertLink is one row of transit_links. Both ends are named by their
// (osm_id, line) key, because station ids are only known once the stations
// are written.
type UpsertLink struct {
	FromOSMID int64
	FromLine  string
	ToOSMID   int64
	ToLine    string
	Kind      string
	DistanceM int
}
