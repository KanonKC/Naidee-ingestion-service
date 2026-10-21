package filter

import (
	"context"
	"errors"
	"testing"
	"time"

	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/repositories/filterrun"
)

func TestRunWithNoUnfilteredPostsSubmitsNothing(t *testing.T) {
	posts := newFakeIgRawPostRepo()
	runs := newFakeFilterRunRepo()
	client := &fakeFilterClient{}

	summary, err := newTestService(posts, runs, client).Run(context.Background())
	if err != nil {
		t.Fatalf("Run() returned an error: %v", err)
	}

	if client.submitCount() != 0 {
		t.Errorf("submitted %d batches, want none", client.submitCount())
	}
	if summary.Status != filterrun.StatusCompleted {
		t.Errorf("status = %q, want %q", summary.Status, filterrun.StatusCompleted)
	}
}

func TestRunSettlesCaptionlessPostsBeforeSubmitting(t *testing.T) {
	posts := newFakeIgRawPostRepo()
	posts.captionless = 7
	runs := newFakeFilterRunRepo()

	if _, err := newTestService(posts, runs, &fakeFilterClient{}).Run(context.Background()); err != nil {
		t.Fatalf("Run() returned an error: %v", err)
	}

	if posts.settleCalls != 1 {
		t.Errorf("MarkNotEventForCaptionless called %d times, want 1", posts.settleCalls)
	}
}

func TestRunWritesTheVerdictForEveryResult(t *testing.T) {
	posts := newFakeIgRawPostRepo(samplePost(1), samplePost(2))
	runs := newFakeFilterRunRepo()
	client := &fakeFilterClient{
		pollsBeforeEnd: 2,
		results: []claude.FilterResult{
			{RawPostID: 1, IsEvent: true},
			{RawPostID: 2, IsEvent: false},
		},
	}

	summary, err := newTestService(posts, runs, client).Run(context.Background())
	if err != nil {
		t.Fatalf("Run() returned an error: %v", err)
	}

	if isEvent, judged := posts.verdict(1); !judged || !isEvent {
		t.Errorf("post 1: is_event = %v (judged: %v), want true", isEvent, judged)
	}
	if isEvent, judged := posts.verdict(2); !judged || isEvent {
		t.Errorf("post 2: is_event = %v (judged: %v), want false", isEvent, judged)
	}

	if summary.PostsSucceeded != 2 {
		t.Errorf("posts_succeeded = %d, want 2", summary.PostsSucceeded)
	}
	// Only the true verdict counts as an event found; the false one is a
	// successful answer that happens to say no.
	if summary.EventsFound != 1 {
		t.Errorf("events_found = %d, want 1", summary.EventsFound)
	}
	if summary.PostsFailed != 0 {
		t.Errorf("posts_failed = %d, want 0", summary.PostsFailed)
	}
	if runs.last().Status != filterrun.StatusCompleted {
		t.Errorf("run status = %q, want %q", runs.last().Status, filterrun.StatusCompleted)
	}
}

// A failed item must leave is_event NULL, which is the only thing that gets the
// post retried on the next run.
func TestRunLeavesAFailedPostUnjudged(t *testing.T) {
	posts := newFakeIgRawPostRepo(samplePost(1), samplePost(2))
	runs := newFakeFilterRunRepo()
	client := &fakeFilterClient{
		results: []claude.FilterResult{
			{RawPostID: 1, Error: errors.New("invalid json")},
			{RawPostID: 2, IsEvent: true},
		},
	}

	summary, err := newTestService(posts, runs, client).Run(context.Background())
	if err != nil {
		t.Fatalf("Run() returned an error: %v", err)
	}

	if _, judged := posts.verdict(1); judged {
		t.Error("post 1 was judged despite its request failing, want is_event left NULL")
	}
	if summary.PostsFailed != 1 {
		t.Errorf("posts_failed = %d, want 1", summary.PostsFailed)
	}
	if summary.PostsSucceeded != 1 {
		t.Errorf("posts_succeeded = %d, want 1", summary.PostsSucceeded)
	}
}

// A partially delivered batch must not silently drop the posts it omitted.
func TestRunCountsAPostWithNoResultAsFailed(t *testing.T) {
	posts := newFakeIgRawPostRepo(samplePost(1), samplePost(2))
	runs := newFakeFilterRunRepo()
	client := &fakeFilterClient{results: []claude.FilterResult{{RawPostID: 1, IsEvent: true}}}

	summary, err := newTestService(posts, runs, client).Run(context.Background())
	if err != nil {
		t.Fatalf("Run() returned an error: %v", err)
	}

	if _, judged := posts.verdict(2); judged {
		t.Error("post 2 was judged despite getting no result, want is_event left NULL")
	}
	if summary.PostsFailed != 1 {
		t.Errorf("posts_failed = %d, want 1", summary.PostsFailed)
	}
}

func TestRunFailsWhenTheBatchCannotBeSubmitted(t *testing.T) {
	posts := newFakeIgRawPostRepo(samplePost(1))
	runs := newFakeFilterRunRepo()
	client := &fakeFilterClient{submitErr: errors.New("anthropic is down")}

	if _, err := newTestService(posts, runs, client).Run(context.Background()); err == nil {
		t.Fatal("Run() returned no error, want the submit failure")
	}

	if _, judged := posts.verdict(1); judged {
		t.Error("post 1 was judged even though the batch never landed")
	}
	if runs.last().Status != filterrun.StatusFailed {
		t.Errorf("run status = %q, want %q", runs.last().Status, filterrun.StatusFailed)
	}
}

// A run overlapping the next cron tick must be skipped, not double-submitted.
func TestOverlappingRunIsSkipped(t *testing.T) {
	posts := newFakeIgRawPostRepo(samplePost(1))
	runs := newFakeFilterRunRepo()
	block := make(chan struct{})
	client := &fakeFilterClient{block: block, results: []claude.FilterResult{{RawPostID: 1, IsEvent: true}}}
	service := newTestService(posts, runs, client)

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		if _, err := service.Run(context.Background()); err != nil {
			t.Errorf("first Run() returned an error: %v", err)
		}
	}()

	// Wait until the first run is genuinely inside SubmitFilter before racing it.
	waitFor(t, func() bool { return client.submitCount() == 1 })

	summary, err := service.Run(context.Background())
	if err != nil {
		t.Fatalf("second Run() returned an error: %v", err)
	}
	if summary != nil {
		t.Errorf("second Run() returned %+v, want nil (skipped)", summary)
	}

	close(block)
	<-firstDone

	if client.submitCount() != 1 {
		t.Errorf("submitted %d batches, want 1", client.submitCount())
	}
}

func TestTriggerAsyncRejectsALimitLargerThanABatchCanHold(t *testing.T) {
	service := newTestService(newFakeIgRawPostRepo(), newFakeFilterRunRepo(), &fakeFilterClient{})

	_, started, err := service.TriggerAsync(context.Background(), 1_000_000)
	if !errors.Is(err, ErrInvalidLimit) {
		t.Errorf("err = %v, want ErrInvalidLimit", err)
	}
	if started {
		t.Error("TriggerAsync reported a started run for an invalid limit")
	}
}

// waitFor polls a condition rather than sleeping a fixed amount, so a slow
// machine does not turn into a flaky test.
func waitFor(t *testing.T, condition func() bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("timed out waiting for condition")
}
