package claude

import (
	"context"
	"time"
)

// FilterRequest is one raw post handed to the filter model. Same three facts as
// ExtractionRequest — posted_at is still sent because "งานเสาร์นี้" reads as an
// announcement and a bare "เมื่อวาน" does not.
type FilterRequest struct {
	RawPostID int64
	PostedAt  time.Time
	Caption   string
}

// FilterResult is one post's verdict. Error is set when this specific request
// failed; the caller leaves is_event NULL for it so the next run retries.
type FilterResult struct {
	RawPostID int64
	IsEvent   bool
	Error     error
	// Call is the raw request outcome, for the admin call log.
	Call CallInfo
}

// FilterClient is the gate contract, deliberately separate from BatchClient:
// the two batches run different prompts against different token budgets, and a
// caller of one has no business reaching the other.
type FilterClient interface {
	SubmitFilter(ctx context.Context, reqs []FilterRequest) (batchID string, err error)
	PollFilter(ctx context.Context, batchID string) (status BatchStatus, err error)
	FetchFilterResults(ctx context.Context, batchID string) ([]FilterResult, error)
}

// filterPayload is the whole JSON contract of the filter prompt. One field is
// the point: everything else the model might want to say costs tokens that the
// extraction pass will pay for anyway.
type filterPayload struct {
	IsEvent bool `json:"is_event"`
}
