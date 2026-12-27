package foodplace

// Values of food_places.location_status.
const (
	StatusPending  = "pending"
	StatusFound    = "found"
	StatusNotFound = "not_found"
	// StatusNoPlace is a shop whose post does not say where it is.
	StatusNoPlace = "no_place"
)

// UpsertFoodPlace is one branch of a shop as a post describes it.
type UpsertFoodPlace struct {
	Name   string
	NameTH *string
	Branch *string
	// NameKey and BranchKey identify the place across posts.
	NameKey      string
	BranchKey    string
	PlaceQueries []string
	AddressText  *string
	InBangkok    *bool
	Categories   []string
	PriceMin     *int
	PriceMax     *int
	PriceText    *string
}

// PendingPlace is a place waiting to be geocoded.
type PendingPlace struct {
	ID           int64
	Name         string
	PlaceQueries []string
}

// SetLocation is a geocoded pin.
type SetLocation struct {
	ID          int64
	Lat         float64
	Lng         float64
	Precision   string
	AddressText string
}
