package igrawpost

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ListUnprocessedFood returns captioned posts of food sources that still owe an
// extraction, newest first: the newest post about a shop is the one whose
// details are kept.
func (r *Repository) ListUnprocessedFood(ctx context.Context, limit int) ([]UnprocessedPost, error) {
	rows, err := r.db.Query(ctx, `
		SELECT p.id, p.posted_at, p.caption
		FROM ig_raw_posts p
		JOIN ig_sources s ON s.id = p.source_id
		WHERE s.kind = 'food'
		  AND p.processed_at IS NULL
		  AND p.caption IS NOT NULL
		  AND p.caption <> ''
		ORDER BY p.posted_at DESC
		LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("list unprocessed food posts: %w", err)
	}
	posts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (UnprocessedPost, error) {
		var post UnprocessedPost
		err := row.Scan(&post.ID, &post.PostedAt, &post.Caption)
		return post, err
	})
	if err != nil {
		return nil, fmt.Errorf("scan unprocessed food posts: %w", err)
	}
	return posts, nil
}
