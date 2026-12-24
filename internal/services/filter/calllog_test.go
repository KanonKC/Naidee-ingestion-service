package filter

import (
	"context"
	"errors"
	"sync"
	"testing"

	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/repositories/llmcall"
)

type fakeCallLog struct {
	mu      sync.Mutex
	prompts []string
	calls   []llmcall.CreateLLMCall
}

func (f *fakeCallLog) EnsurePrompt(_ context.Context, hash, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.prompts = append(f.prompts, hash)
	return nil
}

func (f *fakeCallLog) InsertMany(_ context.Context, calls []llmcall.CreateLLMCall) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, calls...)
	return nil
}

func TestRunLogsEveryRequestWithItsRawResponse(t *testing.T) {
	posts := newFakeIgRawPostRepo(samplePost(1), samplePost(2), samplePost(3))
	runs := newFakeFilterRunRepo()
	client := &fakeFilterClient{results: []claude.FilterResult{
		{RawPostID: 1, IsEvent: true, Call: claude.CallInfo{ResultType: "succeeded", Raw: `{"custom_id":"1"}`, Text: `{"is_event": true}`, InputTokens: 120, OutputTokens: 7}},
		{RawPostID: 2, Error: errors.New("invalid json"), Call: claude.CallInfo{ResultType: "succeeded", Raw: `{"custom_id":"2"}`, Text: "not json"}},
		// post 3 gets no result line at all
	}}
	callLog := &fakeCallLog{}

	service := newTestService(posts, runs, client)
	service.SetCallLog(callLog)
	if _, err := service.Run(context.Background()); err != nil {
		t.Fatalf("Run() returned an error: %v", err)
	}

	if len(callLog.prompts) != 1 || callLog.prompts[0] != claude.FilterPrompt().Hash {
		t.Errorf("prompts stored = %v, want the filter prompt once", callLog.prompts)
	}
	if len(callLog.calls) != 3 {
		t.Fatalf("logged %d calls, want one per submitted post (3)", len(callLog.calls))
	}

	byPost := map[int64]llmcall.CreateLLMCall{}
	for _, call := range callLog.calls {
		byPost[call.RawPostID] = call
	}

	ok := byPost[1]
	if ok.Result != llmcall.ResultSucceeded || ok.ResponseRaw == nil || *ok.ResponseRaw != `{"custom_id":"1"}` {
		t.Errorf("post 1 = %+v, want succeeded with its raw response", ok)
	}
	if ok.InputTokens == nil || *ok.InputTokens != 120 {
		t.Errorf("post 1 input tokens = %v, want 120", ok.InputTokens)
	}
	if parsed, _ := ok.Parsed.(map[string]any); parsed["is_event"] != true {
		t.Errorf("post 1 parsed = %v, want is_event true", ok.Parsed)
	}
	if byPost[2].Result != llmcall.ResultParseFailed || byPost[2].Error == nil {
		t.Errorf("post 2 = %+v, want parse_failed with an error", byPost[2])
	}
	if byPost[3].Result != llmcall.ResultMissing {
		t.Errorf("post 3 result = %q, want missing", byPost[3].Result)
	}
	if byPost[1].RunID == 0 || byPost[1].BatchID == nil {
		t.Errorf("call is not tied to its run and batch: %+v", byPost[1])
	}
}

// A backend other than Claude describes its own calls, so the admin page never
// credits a Jev verdict to the Claude model.
func TestRunLogsTheBackendThatAnswered(t *testing.T) {
	prompt := claude.NewPrompt("jev question")
	client := &fakeFilterClient{results: []claude.FilterResult{{RawPostID: 1, IsEvent: true, Call: claude.CallInfo{
		ResultType: "succeeded", Raw: `{"model":"jev-1.16.0"}`, Provider: "jev", Model: "jev-1.16.0",
		Request: map[string]any{"model": "jev-1.16.0"}, Prompt: &prompt,
	}}}}
	callLog := &fakeCallLog{}
	service := newTestService(newFakeIgRawPostRepo(samplePost(1)), newFakeFilterRunRepo(), client)
	service.SetCallLog(callLog)
	if _, err := service.Run(context.Background()); err != nil {
		t.Fatal(err)
	}

	call := callLog.calls[0]
	if call.Provider != "jev" || call.Model != "jev-1.16.0" || *call.PromptHash != prompt.Hash {
		t.Errorf("call = %+v, want it logged as jev", call)
	}
	if request, _ := call.Request.(map[string]any); request["model"] != "jev-1.16.0" {
		t.Errorf("request = %v, want the one jev was sent", call.Request)
	}
	if len(callLog.prompts) != 1 || callLog.prompts[0] != prompt.Hash {
		t.Errorf("prompts = %v, want only the jev prompt", callLog.prompts)
	}
}
