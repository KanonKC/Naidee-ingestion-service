package typesafe

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/claude"
)

func newTestFilter(t *testing.T, handler http.HandlerFunc) *Filter {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	cfg := &config.Configurations{Filter: config.FilterConfigurations{
		Provider: config.FilterProviderJEV,
		JEV: config.JEVConfigurations{
			APIKey:         "test-key",
			BaseURL:        server.URL,
			Model:          "jev-1.16.0",
			Threshold:      0.5,
			Concurrency:    3,
			RequestTimeout: 5 * time.Second,
			MaxRetries:     2,
		},
	}}
	f := NewFilter(cfg)
	f.backoff = func(int) time.Duration { return time.Millisecond }
	return f
}

func noulBody(value float64) string {
	return `{"model":"jev-1.16.0","answers":{"is_event":{"type":"noul","noul":` +
		strconvFloat(value) + `}},"usage":{"input_tokens":120,"output_tokens":0}}`
}

func strconvFloat(v float64) string {
	b, _ := json.Marshal(v)
	return string(b)
}

// The request has to carry the key, the pinned model, both state fields and a
// noul question under our id — that is the whole wire contract.
func TestSubmitFilterSendsTheDocumentedRequestShape(t *testing.T) {
	f := newTestFilter(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/systemone" || r.Method != http.MethodPost {
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer test-key" {
			t.Errorf("unexpected auth header %q", got)
		}
		var body struct {
			Model     string            `json:"model"`
			State     map[string]string `json:"state"`
			Questions map[string]struct {
				Type     string            `json:"type"`
				Criteria map[string]string `json:"criteria"`
			} `json:"questions"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode body: %v", err)
		}
		if body.Model != "jev-1.16.0" {
			t.Errorf("model = %q", body.Model)
		}
		if body.State["caption"] != "คอนเสิร์ตเสาร์นี้" || body.State["posted_at"] != "2026-12-17T10:00:00+07:00" {
			t.Errorf("state = %+v", body.State)
		}
		q, ok := body.Questions[isEventQuestionID]
		if !ok || q.Type != "noul" || q.Criteria["true"] == "" || q.Criteria["false"] == "" {
			t.Errorf("questions = %+v", body.Questions)
		}
		_, _ = w.Write([]byte(noulBody(0.9)))
	})

	posted := time.Date(2026, 12, 17, 3, 0, 0, 0, time.UTC)
	id, err := f.SubmitFilter(context.Background(), []claude.FilterRequest{{RawPostID: 7, PostedAt: posted, Caption: "คอนเสิร์ตเสาร์นี้"}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	results, err := f.FetchFilterResults(context.Background(), id)
	if err != nil {
		t.Fatalf("fetch: %v", err)
	}
	if len(results) != 1 || results[0].RawPostID != 7 || !results[0].IsEvent || results[0].Error != nil {
		t.Fatalf("results = %+v", results)
	}
}

func TestDecodeAnswerAppliesThreshold(t *testing.T) {
	cases := []struct {
		noul float64
		want bool
	}{{0.49, false}, {0.5, true}, {0.97, true}, {0.0, false}}
	for _, c := range cases {
		v := c.noul
		resp := &systemOneResponse{Answers: map[string]answer{isEventQuestionID: {Type: "noul", Noul: &v}}}
		got := decodeAnswer(1, resp, 0.5)
		if got.Error != nil || got.IsEvent != c.want {
			t.Errorf("noul %v: got %+v, want is_event=%v", c.noul, got, c.want)
		}
	}
}

// A response without our answer must be a per-post error, never a silent
// "not an event" — that would drop the post for good.
func TestDecodeAnswerMissingNoulIsAnError(t *testing.T) {
	got := decodeAnswer(1, &systemOneResponse{Answers: map[string]answer{}}, 0.5)
	if got.Error == nil {
		t.Fatalf("expected an error, got %+v", got)
	}
	bad := 1.5
	got = decodeAnswer(1, &systemOneResponse{Answers: map[string]answer{isEventQuestionID: {Noul: &bad}}}, 0.5)
	if got.Error == nil {
		t.Fatalf("expected out-of-range error, got %+v", got)
	}
}

func TestRateLimitIsRetried(t *testing.T) {
	var calls atomic.Int32
	f := newTestFilter(t, func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_, _ = w.Write([]byte(noulBody(0.1)))
	})

	id, err := f.SubmitFilter(context.Background(), []claude.FilterRequest{{RawPostID: 1, PostedAt: time.Now(), Caption: "x"}})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	results, _ := f.FetchFilterResults(context.Background(), id)
	if results[0].Error != nil || results[0].IsEvent {
		t.Fatalf("expected a retried not-event verdict, got %+v", results[0])
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 calls, got %d", calls.Load())
	}
}

// A 422 is our bug, not a blip: retrying it only burns rate limit.
func TestValidationErrorIsNotRetriedAndFailsOnlyThatPost(t *testing.T) {
	var calls atomic.Int32
	f := newTestFilter(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusUnprocessableEntity)
		_, _ = w.Write([]byte(`{"error":"questions.is_event: bad"}`))
	})

	id, err := f.SubmitFilter(context.Background(), []claude.FilterRequest{{RawPostID: 1, PostedAt: time.Now(), Caption: "x"}})
	if err != nil {
		t.Fatalf("a per-post failure must not fail the batch: %v", err)
	}
	status, err := f.PollFilter(context.Background(), id)
	if err != nil || !status.Ended || status.Errored != 1 {
		t.Fatalf("status = %+v, err = %v", status, err)
	}
	results, _ := f.FetchFilterResults(context.Background(), id)
	if results[0].Error == nil {
		t.Fatal("expected a per-post error")
	}
	if calls.Load() != 1 {
		t.Fatalf("expected exactly 1 call, got %d", calls.Load())
	}
}

func TestEveryPostGetsAResult(t *testing.T) {
	f := newTestFilter(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(noulBody(0.8)))
	})

	reqs := make([]claude.FilterRequest, 25)
	for i := range reqs {
		reqs[i] = claude.FilterRequest{RawPostID: int64(i + 1), PostedAt: time.Now(), Caption: "x"}
	}
	id, err := f.SubmitFilter(context.Background(), reqs)
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	results, _ := f.FetchFilterResults(context.Background(), id)
	seen := map[int64]bool{}
	for _, r := range results {
		if r.Error != nil || !r.IsEvent {
			t.Fatalf("unexpected result %+v", r)
		}
		seen[r.RawPostID] = true
	}
	if len(seen) != len(reqs) {
		t.Fatalf("expected %d distinct posts, got %d", len(reqs), len(seen))
	}
	// Fetched once, then forgotten.
	if _, err := f.FetchFilterResults(context.Background(), id); err == nil {
		t.Fatal("expected the second fetch to fail")
	}
}

func TestSubmitRefusesAnEmptyBatch(t *testing.T) {
	f := newTestFilter(t, func(http.ResponseWriter, *http.Request) {})
	if _, err := f.SubmitFilter(context.Background(), nil); err == nil {
		t.Fatal("expected an error")
	}
}

// The admin call log has to show what Jev was asked and what it said.
func TestResultsDescribeTheirCall(t *testing.T) {
	f := newTestFilter(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(noulBody(0.9))) })
	id, err := f.SubmitFilter(context.Background(), []claude.FilterRequest{{RawPostID: 1, PostedAt: time.Now(), Caption: "x"}})
	if err != nil {
		t.Fatal(err)
	}
	if !OwnsBatch(id) || OwnsBatch("msgbatch_123") {
		t.Errorf("OwnsBatch does not recognise %q", id)
	}
	results, _ := f.FetchFilterResults(context.Background(), id)
	call := results[0].Call
	if call.Provider != "jev" || call.ResultType != "succeeded" || call.Raw != noulBody(0.9) || call.InputTokens != 120 || call.Prompt == nil {
		t.Errorf("call = %+v", call)
	}
}
