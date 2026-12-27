package igrawpost

import (
	"context"
	"fmt"
	"time"

	"event/ingestion-service/internal/logging"
)

// ListWithoutImage returns the posts of events and of places on the food map whose
// image has not been copied to our storage, or was copied at full size before
// images were shrunk: unfinished events first, then food. Posts already tried
// since retryBefore are left out.
//
// Food posts never finish, so an expired link of theirs is always looked up again.
// An event with no end date counts as unfinished for a day after it starts,
// because start_at is often midnight.
func (r *Repository) ListWithoutImage(ctx context.Context, retryBefore time.Time) ([]PostImage, error) {
	logger := r.logger.SetContext("repository.igRawPost.listWithoutImage", logging.SetContextOptions{Silent: true})

	const query = `
		SELECT p.id, p.ig_media_id, s.username, s.is_active, p.media_type,
		       p.media_url, p.thumbnail_url, p.posted_at, p.image_url,
		       f.on_map OR ev.unfinished AS unfinished
		FROM ig_raw_posts p
		JOIN ig_sources s ON s.id = p.source_id
		LEFT JOIN events e ON e.raw_post_id = p.id AND e.is_event = true
		CROSS JOIN LATERAL (
		    SELECT COALESCE(COALESCE(e.end_at, e.start_at + interval '1 day') >= now(), false) AS unfinished
		) ev
		CROSS JOIN LATERAL (
		    SELECT EXISTS (
		        SELECT 1
		        FROM food_place_posts fp
		        JOIN food_places f ON f.id = fp.place_id
		        WHERE fp.raw_post_id = p.id AND f.is_hidden = false AND f.in_bangkok IS DISTINCT FROM false
		    ) AS on_map
		) f
		WHERE (e.id IS NOT NULL OR f.on_map)
		  AND (p.image_url IS NULL OR p.image_url NOT LIKE '%/posts/w800/%')
		  AND (p.image_checked_at IS NULL OR p.image_checked_at < $1)
		ORDER BY ev.unfinished DESC, f.on_map DESC, (p.image_url IS NOT NULL), p.posted_at DESC`

	rows, err := r.db.Query(ctx, query, retryBefore)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to list posts without an image", Error: err})
		return nil, fmt.Errorf("list ig_raw_posts without image: %w", err)
	}
	defer rows.Close()

	posts := make([]PostImage, 0)
	for rows.Next() {
		var post PostImage
		if err := rows.Scan(
			&post.ID, &post.IgMediaID, &post.Username, &post.SourceActive, &post.MediaType,
			&post.MediaURL, &post.ThumbnailURL, &post.PostedAt, &post.ImageURL, &post.Unfinished,
		); err != nil {
			logger.Error(logging.Meta{Message: "Failed to scan post image row", Error: err})
			return nil, fmt.Errorf("scan ig_raw_posts row: %w", err)
		}
		posts = append(posts, post)
	}
	if err := rows.Err(); err != nil {
		logger.Error(logging.Meta{Message: "Failed while iterating post image rows", Error: err})
		return nil, fmt.Errorf("iterate ig_raw_posts: %w", err)
	}
	return posts, nil
}

// SetImage records the permanent link of a copied image.
func (r *Repository) SetImage(ctx context.Context, id int64, imageURL string) error {
	const query = `UPDATE ig_raw_posts SET image_url = $2, image_checked_at = now() WHERE id = $1`
	return r.execImage(ctx, "repository.igRawPost.setImage", query, id, imageURL)
}

// MarkImageChecked notes a failed attempt, so the post waits before the next one.
func (r *Repository) MarkImageChecked(ctx context.Context, id int64) error {
	const query = `UPDATE ig_raw_posts SET image_checked_at = now() WHERE id = $1`
	return r.execImage(ctx, "repository.igRawPost.markImageChecked", query, id)
}

func (r *Repository) execImage(ctx context.Context, name, query string, args ...any) error {
	if _, err := r.db.Exec(ctx, query, args...); err != nil {
		r.logger.SetContext(name, logging.SetContextOptions{Silent: true}).
			Error(logging.Meta{Message: "Failed to update post image", Data: map[string]any{"raw_post_id": args[0]}, Error: err})
		return fmt.Errorf("update ig_raw_post image: %w", err)
	}
	return nil
}
