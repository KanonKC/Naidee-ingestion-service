package geocode

// searchResult is one entry of the Nominatim /search jsonv2 array. Nominatim
// returns lat/lon as strings, not numbers.
type searchResult struct {
	Lat string `json:"lat"`
	Lon string `json:"lon"`
	// Name is the match alone, DisplayName its whole address.
	Name        string `json:"name"`
	DisplayName string `json:"display_name"`
	// Category and Type are the OSM tag of the match, such as shop=mall.
	Category string `json:"category"`
	Type     string `json:"type"`
	// Address is only sent when addressdetails is asked for.
	Address struct {
		Province string `json:"ISO3166-2-lvl4"`
	} `json:"address"`
}
