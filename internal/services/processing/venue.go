package processing

import (
	"context"
	"math"
	"strings"
	"time"
	"unicode"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/geocode"
	"event/ingestion-service/internal/repositories/venue"
)

// normalizeVenueName is the key names are matched on, in venues and in
// venue_aliases alike.
//
// It lowercases (captions mix Thai and English freely), collapses runs of
// whitespace, and trims trailing punctuation. That is enough to unify
// "BACC", "bacc" and "BACC  ", and deliberately not enough to unify "BACC" with
// "หอศิลป์กรุงเทพ": those meet through an alias or through their location.
//
// Core-Service has the same function (src/libs/venue-merge.ts). Changing this
// one changes which rows are considered the same venue, so a future edit needs
// both sides and a backfill.
func normalizeVenueName(raw string) string {
	lowered := strings.ToLower(strings.TrimSpace(raw))

	// strings.Fields splits on any run of whitespace, which collapses double
	// spaces, tabs and stray newlines in one pass.
	collapsed := strings.Join(strings.Fields(lowered), " ")

	return strings.TrimRightFunc(collapsed, func(r rune) bool {
		return unicode.IsPunct(r) || unicode.IsSpace(r)
	})
}

// resolvedVenue is where an event takes place.
type resolvedVenue struct {
	venueID int64
	// detailText names the place inside the venue, or is nil.
	detailText *string
	// geocoded reports whether a geocode call found a location.
	geocoded bool
}

// resolveVenue maps an extracted venue name to a venues row: by name, by another
// name of the venue, and then by location, geocoding only names never seen
// before. A location inside an existing venue's radius is that venue; only a
// location no venue covers becomes a new row. It returns nil for a name with
// nothing in it.
//
// A failure here is never fatal to the post: the event row is already written,
// and an event with no venue is worth more than no event at all.
func (s *Service) resolveVenue(
	ctx context.Context,
	logger *logging.TLogger,
	rawName string,
	rawNameTH *string,
) (*resolvedVenue, error) {
	nameNormalized := normalizeVenueName(rawName)
	if nameNormalized == "" {
		return nil, nil
	}

	existing, err := s.venueRepo.FindByNormalizedName(ctx, nameNormalized)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		// Already known. Nothing is re-geocoded, so geocoded_at stays put —
		// which is exactly what makes "same venue, second post" free.
		logger.Info(logging.Meta{
			Message: "venue resolved",
			Data:    map[string]any{"venue_id": existing.ID, "name": existing.Name, "cached": true},
		})
		return &resolvedVenue{venueID: existing.ID, detailText: existing.DetailText}, nil
	}

	request := venue.CreateVenue{
		Name:           strings.TrimSpace(rawName),
		NameNormalized: nameNormalized,
		NameTH:         trimmedOrNil(rawNameTH),
	}

	geocoded := false
	coordinates, geocodeErr := s.geocoder.Geocode(ctx, rawName)
	switch {
	case geocodeErr != nil:
		// A geocode outage must not stop events from landing. The venue is
		// created without a pin and can be filled in later by hand or by the
		// retry job in a future phase.
		logger.Warn(logging.Meta{
			Message: "geocode failed",
			Data:    map[string]any{"venue_name": rawName},
			Error:   geocodeErr,
		})

	case coordinates == nil:
		logger.Warn(logging.Meta{
			Message: "geocode not found",
			Data:    map[string]any{"venue_name": rawName},
		})

	default:
		covering, err := s.matchByLocation(ctx, logger, request, coordinates)
		if err != nil {
			return nil, err
		}
		if covering != nil {
			return covering, nil
		}

		now := time.Now()
		request.Lat = &coordinates.Lat
		request.Lng = &coordinates.Lng
		request.GeocodedAt = &now
		if coordinates.DisplayName != "" {
			request.AddressText = &coordinates.DisplayName
		}
		geocoded = true
	}

	venueID, err := s.venueRepo.Create(ctx, request)
	if err != nil {
		return nil, err
	}

	logger.Info(logging.Meta{
		Message: "venue resolved",
		Data:    map[string]any{"venue_id": venueID, "name": request.Name, "cached": false, "geocoded": geocoded},
	})
	return &resolvedVenue{venueID: venueID, geocoded: geocoded}, nil
}

// matchByLocation returns the existing venue whose radius covers the new name's
// location, or nil. The name is saved as an alias of that venue, so the next
// post that uses it costs no geocode call.
func (s *Service) matchByLocation(
	ctx context.Context,
	logger *logging.TLogger,
	request venue.CreateVenue,
	coordinates *geocode.Coordinates,
) (*resolvedVenue, error) {
	defaultRadiusM := s.cfg().Geocode.VenueDefaultRadiusM
	covering, err := s.venueRepo.FindCovering(ctx, coordinates.Lat, coordinates.Lng, defaultRadiusM)
	if err != nil || covering == nil {
		return nil, err
	}

	detailText := placeInside(covering, request, defaultRadiusM)
	if err := s.venueRepo.CreateAlias(ctx, venue.CreateAlias{
		VenueID:        covering.ID,
		Name:           request.Name,
		NameNormalized: request.NameNormalized,
		DetailText:     detailText,
	}); err != nil {
		// The match itself stands. Without the alias the name is only geocoded
		// again next time.
		logger.Warn(logging.Meta{
			Message: "Failed to save venue alias",
			Data:    map[string]any{"venue_id": covering.ID, "venue_name": request.Name},
			Error:   err,
		})
	}

	logger.Info(logging.Meta{
		Message: "venue matched by location",
		Data: map[string]any{
			"venue_id": covering.ID, "name": covering.Name,
			"venue_name": request.Name, "distance_m": math.Round(covering.DistanceM),
		},
	})
	return &resolvedVenue{venueID: covering.ID, detailText: detailText, geocoded: true}, nil
}

// placeInside returns the name to keep on the event when it is a place inside
// the venue, such as a cinema in a mall, or nil when it is the venue itself
// under another name: within the default radius, or merely spelled differently.
// Core-Service's merge applies the same rule (src/libs/venue-merge.ts).
func placeInside(covering *venue.Nearby, request venue.CreateVenue, defaultRadiusM int) *string {
	if covering.DistanceM <= float64(defaultRadiusM) || spelling(covering.Name) == spelling(request.Name) {
		return nil
	}
	if request.NameTH != nil {
		return request.NameTH
	}
	return &request.Name
}

// spelling drops the differences that do not make another place: case, spacing,
// punctuation, center/centre.
func spelling(name string) string {
	letters := strings.Map(func(r rune) rune {
		if unicode.IsLetter(r) || unicode.IsMark(r) || unicode.IsNumber(r) {
			return r
		}
		return -1
	}, strings.ToLower(name))
	return strings.ReplaceAll(letters, "center", "centre")
}

// trimmedOrNil trims whitespace and turns an empty result into nil, so a blank
// or missing venue_name_th is stored as NULL rather than an empty string.
func trimmedOrNil(raw *string) *string {
	if raw == nil {
		return nil
	}
	trimmed := strings.TrimSpace(*raw)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}
