package venue

import "time"

// Match is a venue a name belongs to, and what to keep of the name.
type Match struct {
	ID   int64
	Name string
	// DetailText is set when the name is a place inside the venue, such as a
	// cinema in a mall. It fills events.address_detail when the post gives none.
	DetailText *string
}

// Nearby is an existing venue whose radius covers a point.
type Nearby struct {
	ID        int64
	Name      string
	DistanceM float64
}

// CreateAlias records another name of an existing venue.
type CreateAlias struct {
	VenueID        int64
	Name           string
	NameNormalized string
	DetailText     *string
}

// CreateVenue is a newly discovered venue. Lat/Lng/GeocodedAt are all nil when
// geocoding found nothing — the venue still exists, it just has no pin yet.
type CreateVenue struct {
	Name           string
	NameNormalized string
	NameTH         *string
	AddressText    *string
	Lat            *float64
	Lng            *float64
	GeocodedAt     *time.Time
}
