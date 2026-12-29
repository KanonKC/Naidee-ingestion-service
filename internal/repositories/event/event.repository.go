package event

import (
	"context"
	"fmt"

	"event/ingestion-service/internal/logging"

	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	db     *pgxpool.Pool
	logger *logging.TLogger
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db, logger: logging.New(logging.LayerRepository)}
}

// Upsert writes one extracted event, keyed on raw_post_id.
//
// UNIQUE (raw_post_id) is what makes reprocessing an edited caption an UPDATE
// rather than a duplicate row.
//
// Three things are deliberately left alone on conflict:
//
//   - review_status, so a re-run cannot undo an approve/reject an admin already
//     made by hand. (Whether an edited caption *should* reset that decision is
//     an open question — see §13 of the spec.)
//   - venue_id, because venue resolution is a separate step that runs after
//     this one and would otherwise be wiped on every reprocess.
//   - every column in edited_fields: an admin corrected it, and the model would
//     most likely make the same mistake again.
func (r *Repository) Upsert(ctx context.Context, request UpsertEvent) error {
	logger := r.logger.SetContext("repository.event.upsert", logging.SetContextOptions{Silent: true})

	// A non-event is never auto-published however confident the model was:
	// review_status is what the read side filters on, and "confidently not an
	// event" must not read as "publish it".
	const query = `
		INSERT INTO events AS e (
		    raw_post_id, title, address_detail, start_at, end_at,
		    start_time_known, end_time_known, price_text, price_min, price_max,
		    categories, tags, registration_url, is_event, confidence, review_status
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,
		    CASE WHEN $14 AND $15 = 'high' THEN 'auto_published' ELSE 'pending' END
		)
		ON CONFLICT (raw_post_id) DO UPDATE SET
		    title            = CASE WHEN 'title' = ANY(e.edited_fields) THEN e.title ELSE EXCLUDED.title END,
		    address_detail   = CASE WHEN 'address_detail' = ANY(e.edited_fields) THEN e.address_detail ELSE EXCLUDED.address_detail END,
		    start_at         = CASE WHEN 'start_at' = ANY(e.edited_fields) THEN e.start_at ELSE EXCLUDED.start_at END,
		    end_at           = CASE WHEN 'end_at' = ANY(e.edited_fields) THEN e.end_at ELSE EXCLUDED.end_at END,
		    start_time_known = CASE WHEN 'start_time_known' = ANY(e.edited_fields) THEN e.start_time_known ELSE EXCLUDED.start_time_known END,
		    end_time_known   = CASE WHEN 'end_time_known' = ANY(e.edited_fields) THEN e.end_time_known ELSE EXCLUDED.end_time_known END,
		    price_text       = CASE WHEN 'price_text' = ANY(e.edited_fields) THEN e.price_text ELSE EXCLUDED.price_text END,
		    price_min        = CASE WHEN 'price_min' = ANY(e.edited_fields) THEN e.price_min ELSE EXCLUDED.price_min END,
		    price_max        = CASE WHEN 'price_max' = ANY(e.edited_fields) THEN e.price_max ELSE EXCLUDED.price_max END,
		    categories       = CASE WHEN 'categories' = ANY(e.edited_fields) THEN e.categories ELSE EXCLUDED.categories END,
		    tags             = CASE WHEN 'tags' = ANY(e.edited_fields) THEN e.tags ELSE EXCLUDED.tags END,
		    registration_url = CASE WHEN 'registration_url' = ANY(e.edited_fields) THEN e.registration_url ELSE EXCLUDED.registration_url END,
		    is_event         = CASE WHEN 'is_event' = ANY(e.edited_fields) THEN e.is_event ELSE EXCLUDED.is_event END,
		    confidence       = EXCLUDED.confidence,
		    extracted_at     = now()`

	_, err := r.db.Exec(ctx, query,
		request.RawPostID,
		request.Title,
		request.AddressDetail,
		request.StartAt,
		request.EndAt,
		request.StartTimeKnown,
		request.EndTimeKnown,
		request.PriceText,
		request.PriceMin,
		request.PriceMax,
		request.Categories,
		request.Tags,
		request.RegistrationURL,
		request.IsEvent,
		request.Confidence,
	)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to upsert event", Data: map[string]any{"raw_post_id": request.RawPostID}, Error: err})
		return fmt.Errorf("upsert event: %w", err)
	}
	return nil
}

// SetVenue attaches a resolved venue to an already-written event. detailText is
// the place inside the venue the post named, if any; it never replaces a detail
// the post itself gave. Whatever an admin corrected stays.
func (r *Repository) SetVenue(ctx context.Context, rawPostID int64, venueID int64, detailText *string) error {
	logger := r.logger.SetContext("repository.event.setVenue", logging.SetContextOptions{Silent: true})

	const query = `
		UPDATE events
		SET venue_id = CASE WHEN 'venue_id' = ANY(edited_fields) THEN venue_id ELSE $2 END,
		    address_detail = CASE WHEN edited_fields && '{venue_id,address_detail}' THEN address_detail ELSE COALESCE(address_detail, $3) END
		WHERE raw_post_id = $1`

	if _, err := r.db.Exec(ctx, query, rawPostID, venueID, detailText); err != nil {
		logger.Error(logging.Meta{
			Message: "Failed to attach venue to event",
			Data:    map[string]any{"raw_post_id": rawPostID, "venue_id": venueID},
			Error:   err,
		})
		return fmt.Errorf("set event venue: %w", err)
	}
	return nil
}
