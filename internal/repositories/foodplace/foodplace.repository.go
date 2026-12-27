// Package foodplace writes the food map: food_places and the posts that talk
// about them. The tables are owned (migrated) by Core-Service, whose admin page
// edits the same rows.
package foodplace

import (
	"context"
	stderrors "errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// sameShopMeters is how close two rows with one shop name must be to count as one
// branch under two spellings. Neighbouring malls are over 200 m apart.
const sameShopMeters = 50

type Repository struct {
	db *pgxpool.Pool
}

func NewRepository(db *pgxpool.Pool) *Repository { return &Repository{db: db} }

// Upsert finds the place by its key or creates it, and returns its id. A place
// that was merged into another returns that one.
//
// On a known place it only fills in what is missing, because posts are read
// newest first, and nothing at all once an admin has edited it. A place without
// a pin goes back in the geocoding queue when the post brings a new place name.
func (r *Repository) Upsert(ctx context.Context, p UpsertFoodPlace) (id int64, created bool, err error) {
	status := StatusPending
	if len(p.PlaceQueries) == 0 {
		status = StatusNoPlace
	}

	const query = `
		INSERT INTO food_places AS f (
		    name, name_th, branch, name_key, branch_key, place_queries, address_text,
		    in_bangkok, categories, price_min, price_max, price_text, location_status
		) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
		ON CONFLICT (name_key, branch_key) DO UPDATE SET
		    name_th         = CASE WHEN f.edited_at IS NULL THEN COALESCE(f.name_th, EXCLUDED.name_th) ELSE f.name_th END,
		    address_text    = CASE WHEN f.edited_at IS NULL THEN COALESCE(f.address_text, EXCLUDED.address_text) ELSE f.address_text END,
		    in_bangkok      = CASE WHEN f.edited_at IS NULL THEN COALESCE(f.in_bangkok, EXCLUDED.in_bangkok) ELSE f.in_bangkok END,
		    categories      = CASE WHEN f.edited_at IS NULL AND f.categories = '{}' THEN EXCLUDED.categories ELSE f.categories END,
		    price_min       = CASE WHEN f.edited_at IS NULL AND f.price_min IS NULL AND f.price_max IS NULL AND f.price_text IS NULL THEN EXCLUDED.price_min ELSE f.price_min END,
		    price_max       = CASE WHEN f.edited_at IS NULL AND f.price_min IS NULL AND f.price_max IS NULL AND f.price_text IS NULL THEN EXCLUDED.price_max ELSE f.price_max END,
		    price_text      = CASE WHEN f.edited_at IS NULL AND f.price_min IS NULL AND f.price_max IS NULL AND f.price_text IS NULL THEN EXCLUDED.price_text ELSE f.price_text END,
		    location_status = CASE WHEN f.edited_at IS NULL AND f.location_status IN ('no_place', 'not_found') AND NOT EXCLUDED.place_queries <@ f.place_queries
		                           THEN 'pending' ELSE f.location_status END,
		    place_queries   = CASE WHEN f.edited_at IS NULL AND f.location_status IN ('no_place', 'not_found') AND NOT EXCLUDED.place_queries <@ f.place_queries
		                           THEN EXCLUDED.place_queries ELSE f.place_queries END,
		    updated_at      = now()
		RETURNING COALESCE(f.merged_into_id, f.id), (xmax = 0)`

	err = r.db.QueryRow(ctx, query,
		p.Name, p.NameTH, p.Branch, p.NameKey, p.BranchKey, orEmpty(p.PlaceQueries), p.AddressText,
		p.InBangkok, orEmpty(p.Categories), p.PriceMin, p.PriceMax, p.PriceText, status,
	).Scan(&id, &created)
	if err != nil {
		return 0, false, fmt.Errorf("upsert food_place %q: %w", p.Name, err)
	}
	return id, created, nil
}

// ListBranches returns every known branch of a shop: the places that have a
// branch of their own, merged ones resolved to where they went.
func (r *Repository) ListBranches(ctx context.Context, nameKey string) ([]int64, error) {
	rows, err := r.db.Query(ctx, `
		SELECT DISTINCT COALESCE(merged_into_id, id) FROM food_places
		WHERE name_key = $1 AND branch_key <> ''
		ORDER BY 1`, nameKey)
	if err != nil {
		return nil, fmt.Errorf("list branches of %q: %w", nameKey, err)
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return nil, fmt.Errorf("list branches of %q: %w", nameKey, err)
	}
	return ids, nil
}

// FinishPost links a post to exactly the given places and stamps it processed, in
// one transaction, so a failure leaves the post pending with its old links.
func (r *Repository) FinishPost(ctx context.Context, rawPostID int64, placeIDs []int64) error {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin food post %d: %w", rawPostID, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `DELETE FROM food_place_posts WHERE raw_post_id = $1 AND place_id <> ALL($2)`, rawPostID, orEmpty(placeIDs)); err != nil {
		return fmt.Errorf("clear places of post %d: %w", rawPostID, err)
	}
	// Resolved again here: an admin may have merged a place since it was looked up.
	if _, err := tx.Exec(ctx, `
		INSERT INTO food_place_posts (place_id, raw_post_id)
		SELECT DISTINCT COALESCE(merged_into_id, id), $1::bigint FROM food_places WHERE id = ANY($2)
		ON CONFLICT DO NOTHING`, rawPostID, orEmpty(placeIDs)); err != nil {
		return fmt.Errorf("link places of post %d: %w", rawPostID, err)
	}
	if _, err := tx.Exec(ctx, `UPDATE ig_raw_posts SET processed_at = now() WHERE id = $1`, rawPostID); err != nil {
		return fmt.Errorf("mark food post %d processed: %w", rawPostID, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit food post %d: %w", rawPostID, err)
	}
	return nil
}

// ListPending returns the places waiting to be geocoded. Places outside Bangkok
// stay pending and are left out, so opening the map to more provinces later needs
// no second reading of the posts.
func (r *Repository) ListPending(ctx context.Context) ([]PendingPlace, error) {
	rows, err := r.db.Query(ctx, `
		SELECT id, name, place_queries FROM food_places
		WHERE location_status = 'pending' AND merged_into_id IS NULL AND is_hidden = false AND in_bangkok IS DISTINCT FROM false
		ORDER BY id`)
	if err != nil {
		return nil, fmt.Errorf("list pending food_places: %w", err)
	}
	places, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (PendingPlace, error) {
		var p PendingPlace
		err := row.Scan(&p.ID, &p.Name, &p.PlaceQueries)
		return p, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan pending food_places: %w", err)
	}
	return places, nil
}

// SetLocation gives a pending place its pin. When the same shop already has a
// pin at that spot, the place is another spelling of it and is folded into it
// instead. It reports the place it was folded into, or 0.
//
// A place an admin changed in the meantime is left alone.
func (r *Repository) SetLocation(ctx context.Context, request SetLocation) (mergedInto int64, err error) {
	tx, err := r.db.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin food place location: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE food_places
		SET lat = $2, lng = $3, location_precision = $4, address_text = COALESCE(address_text, $5),
		    location_status = 'found', in_bangkok = true, transit_tagged_at = NULL, updated_at = now()
		WHERE id = $1 AND location_status = 'pending' AND merged_into_id IS NULL`,
		request.ID, request.Lat, request.Lng, request.Precision, request.AddressText)
	if err != nil {
		return 0, fmt.Errorf("set food_place %d location: %w", request.ID, err)
	}
	if tag.RowsAffected() == 0 {
		return 0, nil
	}

	// Flat-earth distance is exact enough over a few dozen metres.
	err = tx.QueryRow(ctx, `
		SELECT o.id FROM food_places o
		JOIN food_places p ON p.id = $1 AND o.name_key = p.name_key AND o.id <> p.id
		WHERE o.merged_into_id IS NULL AND o.lat IS NOT NULL
		  AND sqrt(power((o.lat - p.lat) * 111320, 2) + power((o.lng - p.lng) * 111320 * cos(radians(p.lat)), 2)) <= $2
		ORDER BY o.id
		LIMIT 1
		FOR UPDATE OF o`, request.ID, sameShopMeters).Scan(&mergedInto)
	if err != nil && !stderrors.Is(err, pgx.ErrNoRows) {
		return 0, fmt.Errorf("find the same shop as food_place %d: %w", request.ID, err)
	}

	if mergedInto != 0 {
		for _, step := range []string{
			`INSERT INTO food_place_posts (place_id, raw_post_id) SELECT $2::bigint, raw_post_id FROM food_place_posts WHERE place_id = $1::bigint ON CONFLICT DO NOTHING`,
			`DELETE FROM food_place_posts WHERE place_id = $1::bigint AND $2::bigint IS NOT NULL`,
			`UPDATE food_places SET merged_into_id = $2::bigint, updated_at = now() WHERE id = $1::bigint OR merged_into_id = $1::bigint`,
		} {
			if _, err := tx.Exec(ctx, step, request.ID, mergedInto); err != nil {
				return 0, fmt.Errorf("merge food_place %d into %d: %w", request.ID, mergedInto, err)
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit food place location: %w", err)
	}
	return mergedInto, nil
}

// SetNotFound sends a place no search could find to the admin's review list.
func (r *Repository) SetNotFound(ctx context.Context, id int64) error {
	if _, err := r.db.Exec(ctx, `
		UPDATE food_places SET location_status = 'not_found', updated_at = now()
		WHERE id = $1 AND location_status = 'pending'`, id); err != nil {
		return fmt.Errorf("set food_place %d not found: %w", id, err)
	}
	return nil
}

// orEmpty keeps a nil slice from being written as NULL.
func orEmpty[T any](values []T) []T {
	if values == nil {
		return []T{}
	}
	return values
}
