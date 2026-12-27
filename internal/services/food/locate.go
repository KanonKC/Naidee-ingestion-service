package food

import (
	"context"
	"fmt"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/geocode"
	"event/ingestion-service/internal/repositories/foodplace"
	"event/ingestion-service/internal/repositories/foodrun"
)

// locate pins every place still waiting for one. The queries are tried best
// first; the first that finds something wins.
//
// Malls come up again and again, so each query is only asked once per run.
func (s *Service) locate(ctx context.Context, logger *logging.TLogger, counters *foodrun.Counters) error {
	pending, err := s.places.ListPending(ctx)
	if err != nil {
		return err
	}
	if len(pending) == 0 {
		return nil
	}
	logger.Info(logging.Meta{Message: "looking up places", Data: map[string]any{"places": len(pending)}})

	asked := map[string]*geocode.Place{}
	failures := 0
	for _, place := range pending {
		found, err := s.findPlace(ctx, place, asked)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			// The place stays pending for the next run.
			logger.Warn(logging.Meta{Message: "place lookup failed", Data: map[string]any{"place_id": place.ID, "name": place.Name}, Error: err})
			if failures++; failures >= maxGeocodeFailures {
				return fmt.Errorf("geocoder failed %d times in a row, the remaining places are tried again next run: %w", failures, err)
			}
			continue
		}
		failures = 0

		if found == nil {
			if err := s.places.SetNotFound(ctx, place.ID); err != nil {
				return err
			}
			counters.PlacesNotFound++
			logger.Info(logging.Meta{Message: "place not found, waiting for an admin", Data: map[string]any{"place_id": place.ID, "name": place.Name, "queries": place.PlaceQueries}})
			continue
		}

		mergedInto, err := s.places.SetLocation(ctx, foodplace.SetLocation{
			ID: place.ID, Lat: found.Lat, Lng: found.Lng, Precision: found.Precision, AddressText: found.DisplayName,
		})
		if err != nil {
			return err
		}
		counters.PlacesGeocoded++
		if mergedInto != 0 {
			logger.Info(logging.Meta{Message: "same shop at the same spot, places merged", Data: map[string]any{"place_id": place.ID, "merged_into": mergedInto, "name": place.Name}})
		}
	}
	return nil
}

func (s *Service) findPlace(ctx context.Context, place foodplace.PendingPlace, asked map[string]*geocode.Place) (*geocode.Place, error) {
	for _, query := range place.PlaceQueries {
		found, known := asked[query]
		if !known {
			var err error
			if found, err = s.finder.FindBangkokPlace(ctx, query); err != nil {
				return nil, err
			}
			asked[query] = found
		}
		if found != nil {
			return found, nil
		}
	}
	return nil, nil
}
