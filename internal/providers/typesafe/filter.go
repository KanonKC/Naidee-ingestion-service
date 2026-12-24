package typesafe

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/claude"
)

// bangkokTZ matches the Claude filter: posted_at is sent in local time so
// "เสาร์นี้" can be read against it.
var bangkokTZ = time.FixedZone("Asia/Bangkok", 7*60*60)

// Filter is the is_event gate on Jev. It satisfies claude.FilterClient so the
// filter service does not know or care which backend judged a post, and
// switching back to Claude is FILTER_PROVIDER=claude.
//
// The System One API is synchronous with no batch endpoint, so "a batch" here
// is emulated: SubmitFilter makes every call (bounded by Concurrency) and keeps
// the verdicts in memory under a made-up batch id, PollFilter reports it ended,
// and FetchFilterResults hands the verdicts over once and forgets them. The
// filter service already runs off the request path, so blocking in Submit is
// fine, and nothing outlives the process: if it dies mid-run the posts simply
// stay is_event IS NULL and the next run retries them.
type Filter struct {
	src    config.Source
	logger *logging.TLogger
	// backoff is a field so tests do not have to sleep through real backoff.
	backoff func(attempt int) time.Duration

	mu      sync.Mutex
	batches map[string]*batch
	seq     atomic.Int64
}

type batch struct {
	results   []claude.FilterResult
	succeeded int64
	errored   int64
}

var _ claude.FilterClient = (*Filter)(nil)

func NewFilter(cfg config.Source) *Filter {
	return &Filter{
		src:     cfg,
		logger:  logging.New(logging.LayerProvider),
		backoff: defaultBackoff,
		batches: make(map[string]*batch),
	}
}

// batchPrefix marks our made-up batch ids. Anthropic's start with "msgbatch_".
const batchPrefix = "jev-"

// OwnsBatch reports whether batchID came from this backend's SubmitFilter.
func OwnsBatch(batchID string) bool { return strings.HasPrefix(batchID, batchPrefix) }

// postState is what Jev reads. An object rather than a formatted string so the
// two facts are clearly separate fields.
type postState struct {
	PostedAt string `json:"posted_at"`
	Caption  string `json:"caption"`
}

// SubmitFilter judges every post and returns an id to fetch the verdicts by.
// A per-post failure is carried in that post's FilterResult.Error; only an
// empty input is a returned error, matching the Claude backend.
func (p *Filter) SubmitFilter(ctx context.Context, reqs []claude.FilterRequest) (string, error) {
	logger := p.logger.SetContext("provider.typesafe.submitFilter", logging.SetContextOptions{Silent: true})

	if len(reqs) == 0 {
		return "", fmt.Errorf("submitFilter: refusing to create an empty batch")
	}

	// One snapshot for the whole batch: an admin edit applies from the next run,
	// so every post in a run is judged by the same model and threshold.
	jev := p.src.Get().Filter.JEV
	api := &client{
		http:       &http.Client{Timeout: jev.RequestTimeout},
		baseURL:    jev.BaseURL,
		apiKey:     jev.APIKey,
		maxRetries: jev.MaxRetries,
		backoff:    p.backoff,
	}

	results := make([]claude.FilterResult, len(reqs))
	var inputTokens atomic.Int64

	work := make(chan int)
	var wg sync.WaitGroup
	for range jev.Concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range work {
				result, tokens := judge(ctx, api, jev, reqs[i])
				results[i] = result
				inputTokens.Add(tokens)
			}
		}()
	}

	for i := range reqs {
		if ctx.Err() != nil {
			// Shutting down: whatever was not sent yet is left unjudged.
			for j := i; j < len(reqs); j++ {
				results[j] = claude.FilterResult{
					RawPostID: reqs[j].RawPostID,
					Error:     fmt.Errorf("not sent: %w", ctx.Err()),
					Call:      newCallInfo(jev.Model, requestFor(jev.Model, reqs[j])),
				}
			}
			break
		}
		work <- i
	}
	close(work)
	wg.Wait()

	b := &batch{results: results}
	for _, r := range results {
		if r.Error != nil {
			b.errored++
		} else {
			b.succeeded++
		}
	}

	id := fmt.Sprintf(batchPrefix+"%d-%d", time.Now().UnixNano(), p.seq.Add(1))
	p.mu.Lock()
	p.batches[id] = b
	p.mu.Unlock()

	logger.Info(logging.Meta{
		Message: "jev filter requests finished",
		Data: map[string]any{
			"batch_id":     id,
			"requests":     len(reqs),
			"succeeded":    b.succeeded,
			"errored":      b.errored,
			"input_tokens": inputTokens.Load(),
		},
	})

	return id, nil
}

// judge asks Jev about one post.
func judge(ctx context.Context, api *client, jev config.JEVConfigurations, req claude.FilterRequest) (claude.FilterResult, int64) {
	body := requestFor(jev.Model, req)
	call := newCallInfo(jev.Model, body)

	resp, err := api.systemOne(ctx, body)
	if err != nil {
		return claude.FilterResult{RawPostID: req.RawPostID, Error: fmt.Errorf("jev request failed: %w", err), Call: call}, 0
	}

	call.ResultType = "succeeded"
	call.Raw = resp.raw
	call.InputTokens, call.OutputTokens = resp.Usage.InputTokens, resp.Usage.OutputTokens
	if resp.Model != "" {
		call.Model = resp.Model
	}
	result := decodeAnswer(req.RawPostID, resp, jev.Threshold)
	result.Call = call
	return result, resp.Usage.InputTokens
}

// newCallInfo starts a call log entry as a failed one; judge upgrades it.
func newCallInfo(model string, body systemOneRequest) claude.CallInfo {
	return claude.CallInfo{
		ResultType: "errored",
		Provider:   config.FilterProviderJEV,
		Model:      model,
		Request:    map[string]any{"model": body.Model, "state": body.State},
		Prompt:     &isEventPrompt,
	}
}

func requestFor(model string, req claude.FilterRequest) systemOneRequest {
	return systemOneRequest{
		Model: model,
		State: postState{
			PostedAt: req.PostedAt.In(bangkokTZ).Format(time.RFC3339),
			Caption:  req.Caption,
		},
		Questions: map[string]question{
			isEventQuestionID: {
				Type:         "noul",
				Instructions: isEventInstructions,
				Criteria:     isEventCriteria,
			},
		},
	}
}

// decodeAnswer turns the noul probability into a verdict.
func decodeAnswer(rawPostID int64, resp *systemOneResponse, threshold float64) claude.FilterResult {
	ans, ok := resp.Answers[isEventQuestionID]
	if !ok || ans.Noul == nil {
		return claude.FilterResult{RawPostID: rawPostID, Error: fmt.Errorf("jev response has no noul answer for %q", isEventQuestionID)}
	}
	value := *ans.Noul
	if value < 0 || value > 1 {
		return claude.FilterResult{RawPostID: rawPostID, Error: fmt.Errorf("jev noul out of range: %s", strconv.FormatFloat(value, 'f', -1, 64))}
	}
	return claude.FilterResult{RawPostID: rawPostID, IsEvent: value >= threshold}
}

// PollFilter always reports the batch as ended: SubmitFilter only returns once
// every request has an answer.
func (p *Filter) PollFilter(_ context.Context, batchID string) (claude.BatchStatus, error) {
	p.mu.Lock()
	b, ok := p.batches[batchID]
	p.mu.Unlock()
	if !ok {
		return claude.BatchStatus{}, fmt.Errorf("poll jev filter batch %s: unknown batch", batchID)
	}
	return claude.BatchStatus{Ended: true, Succeeded: b.succeeded, Errored: b.errored}, nil
}

// FetchFilterResults hands the verdicts over and drops them from memory.
func (p *Filter) FetchFilterResults(_ context.Context, batchID string) ([]claude.FilterResult, error) {
	p.mu.Lock()
	b, ok := p.batches[batchID]
	delete(p.batches, batchID)
	p.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("fetch jev filter batch %s: unknown batch", batchID)
	}
	return b.results, nil
}
