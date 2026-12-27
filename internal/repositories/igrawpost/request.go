package igrawpost

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"time"
)

// UpsertIgRawPost is one raw post landing in ig_raw_posts.
type UpsertIgRawPost struct {
	SourceID     int64
	IgMediaID    string
	Permalink    string
	Caption      *string
	MediaType    string
	MediaURL     *string
	ThumbnailURL *string
	PostedAt     time.Time
	RawPayload   json.RawMessage
}

// CaptionHash is the fingerprint the upsert compares against the stored one to
// decide whether the caption really changed. A NULL caption has no hash, which
// keeps "never had a caption" distinct from "had one, now empty".
//
// This exists because the processing side reprocesses on demand: when the hash
// moves, the upsert clears processed_at and the next processing run picks the
// post up again. Comparing the caption text directly would work too, but a
// fixed-width hash keeps the comparison cheap on a wide table.
func (r UpsertIgRawPost) CaptionHash() *string {
	if r.Caption == nil {
		return nil
	}
	sum := sha256.Sum256([]byte(*r.Caption))
	hash := hex.EncodeToString(sum[:])
	return &hash
}

// UnprocessedPost is one raw post still owed an extraction pass.
type UnprocessedPost struct {
	ID       int64
	PostedAt time.Time
	Caption  string
}

// UnfilteredPost is one raw post the is_event gate has not judged yet. Same
// shape as UnprocessedPost but a distinct type: they are two different stages of
// the pipeline, and a post being in one says nothing about the other.
type UnfilteredPost struct {
	ID       int64
	PostedAt time.Time
	Caption  string
}

// PostImage is an event or food post whose image is not in our own storage yet.
type PostImage struct {
	ID           int64
	IgMediaID    string
	Username     string
	SourceActive bool
	MediaType    string
	MediaURL     *string
	ThumbnailURL *string
	PostedAt     time.Time
	// ImageURL is set when a copy exists but is still full size.
	ImageURL *string
	// Unfinished is false once the event is over, and always true for food; finished ones are not worth asking
	// Instagram about again.
	Unfinished bool
}
