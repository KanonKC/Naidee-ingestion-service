package filter

// runCounters aggregates per-post results across one run. Single goroutine, so
// no mutex — same as processing's.
type runCounters struct {
	postsSubmitted int
	postsSucceeded int
	postsFailed    int
	eventsFound    int
}

// RunSummary is what a completed run reports back to its caller.
type RunSummary struct {
	RunID          int64   `json:"run_id"`
	BatchID        *string `json:"batch_id"`
	Status         string  `json:"status"`
	PostsSubmitted int     `json:"posts_submitted"`
	PostsSucceeded int     `json:"posts_succeeded"`
	PostsFailed    int     `json:"posts_failed"`
	EventsFound    int     `json:"events_found"`
}
