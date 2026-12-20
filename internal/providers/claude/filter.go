package claude

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"

	"github.com/anthropics/anthropic-sdk-go"
	"github.com/anthropics/anthropic-sdk-go/option"
)

// Filter is the Message Batches client for the is_event gate. It is a separate
// type from Claude rather than a method on it because the two answer different
// questions with different token budgets — sharing a struct would only invite a
// caller to submit one prompt and decode the other.
type Filter struct {
	src    config.Source
	logger *logging.TLogger
}

var _ FilterClient = (*Filter)(nil)

func NewFilter(cfg config.Source) *Filter {
	return &Filter{
		src:    cfg,
		logger: logging.New(logging.LayerProvider),
	}
}

// SubmitFilter sends every unfiltered post as one batch and returns the batch id.
//
// custom_id is the raw post id as a decimal string, for the same reason it is
// in Submit: results come back unordered and that id is the only thing tying a
// verdict to its post.
func (p *Filter) SubmitFilter(ctx context.Context, reqs []FilterRequest) (string, error) {
	logger := p.logger.SetContext("provider.claude.submitFilter", logging.SetContextOptions{Silent: true})

	if len(reqs) == 0 {
		return "", fmt.Errorf("submitFilter: refusing to create an empty batch")
	}

	requests := make([]anthropic.MessageBatchNewParamsRequest, 0, len(reqs))
	for _, req := range reqs {
		requests = append(requests, anthropic.MessageBatchNewParamsRequest{
			CustomID: strconv.FormatInt(req.RawPostID, 10),
			Params: anthropic.MessageBatchNewParamsRequestParams{
				Model:     anthropic.Model(p.cfg().LLM.FilterModel),
				MaxTokens: p.cfg().LLM.FilterMaxTokens,
				System: []anthropic.TextBlockParam{{
					Text: filterSystemPrompt,
					// Identical for every request in the batch, so it is written
					// to cache once and read back for the rest.
					CacheControl: anthropic.NewCacheControlEphemeralParam(),
				}},
				Messages: []anthropic.MessageParam{
					anthropic.NewUserMessage(anthropic.NewTextBlock(
						userMessage(req.PostedAt.In(bangkokTZ).Format(time.RFC3339), req.Caption),
					)),
				},
			},
		})
	}

	batch, err := p.client().Messages.Batches.New(ctx, anthropic.MessageBatchNewParams{Requests: requests})
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to submit filter batch", Data: map[string]any{"requests": len(requests)}, Error: err})
		return "", fmt.Errorf("submit filter message batch: %w", err)
	}

	return batch.ID, nil
}

// PollFilter reports whether the batch has finished processing.
func (p *Filter) PollFilter(ctx context.Context, batchID string) (BatchStatus, error) {
	logger := p.logger.SetContext("provider.claude.pollFilter", logging.SetContextOptions{Silent: true})

	batch, err := p.client().Messages.Batches.Get(ctx, batchID)
	if err != nil {
		logger.Warn(logging.Meta{Message: "Failed to poll filter batch", Data: map[string]any{"batch_id": batchID}, Error: err})
		return BatchStatus{}, fmt.Errorf("poll filter message batch %s: %w", batchID, err)
	}

	return BatchStatus{
		Ended:     batch.ProcessingStatus == anthropic.MessageBatchProcessingStatusEnded,
		Succeeded: batch.RequestCounts.Succeeded,
		Errored:   batch.RequestCounts.Errored,
		Canceled:  batch.RequestCounts.Canceled,
		Expired:   batch.RequestCounts.Expired,
	}, nil
}

// FetchFilterResults streams the batch's .jsonl output and decodes every line.
// A per-item failure is carried in FilterResult.Error rather than returned.
func (p *Filter) FetchFilterResults(ctx context.Context, batchID string) ([]FilterResult, error) {
	logger := p.logger.SetContext("provider.claude.fetchFilterResults", logging.SetContextOptions{Silent: true})

	stream := p.client().Messages.Batches.ResultsStreaming(ctx, batchID)
	defer stream.Close()

	results := make([]FilterResult, 0)
	for stream.Next() {
		entry := stream.Current()

		rawPostID, err := strconv.ParseInt(entry.CustomID, 10, 64)
		if err != nil {
			// Nothing to attribute this line to, so there is no post to mark
			// failed either — all we can do is say that it happened.
			logger.Error(logging.Meta{
				Message: "filter batch result has an unusable custom_id",
				Data:    map[string]any{"batch_id": batchID, "custom_id": entry.CustomID},
				Error:   err,
			})
			continue
		}

		result := decodeFilterEntry(rawPostID, entry)
		result.Call = callInfo(entry)
		results = append(results, result)
	}
	if err := stream.Err(); err != nil {
		logger.Error(logging.Meta{Message: "Failed to read filter batch results", Data: map[string]any{"batch_id": batchID}, Error: err})
		return nil, fmt.Errorf("read results of filter message batch %s: %w", batchID, err)
	}

	return results, nil
}

// decodeFilterEntry turns one .jsonl line into a FilterResult, folding every
// per-item failure mode into the result's Error field.
func decodeFilterEntry(rawPostID int64, entry anthropic.MessageBatchIndividualResponse) FilterResult {
	switch entry.Result.Type {
	case "succeeded":
		// Parsed below.

	case "errored":
		return FilterResult{
			RawPostID: rawPostID,
			Error:     fmt.Errorf("filter request errored: %s: %s", entry.Result.Error.Error.Type, entry.Result.Error.Error.Message),
		}

	case "canceled", "expired":
		return FilterResult{RawPostID: rawPostID, Error: fmt.Errorf("filter request %s", entry.Result.Type)}

	default:
		return FilterResult{RawPostID: rawPostID, Error: fmt.Errorf("unknown batch result type %q", entry.Result.Type)}
	}

	text := messageText(entry.Result.Message)
	if text == "" {
		return FilterResult{RawPostID: rawPostID, Error: fmt.Errorf("model returned no text content")}
	}

	var payload filterPayload
	if err := json.Unmarshal([]byte(stripCodeFence(text)), &payload); err != nil {
		// Note what the model actually said: with a prompt this small, a
		// regression here is almost always visible in one line of output.
		return FilterResult{
			RawPostID: rawPostID,
			Error:     fmt.Errorf("invalid json: %w (response: %s)", err, truncate(text, rawResponseLogLimit)),
		}
	}

	return FilterResult{RawPostID: rawPostID, IsEvent: payload.IsEvent}
}

// cfg is the configuration in force right now. Read it at the point of use:
// admin-edited values can change between runs.
func (p *Filter) cfg() *config.Configurations { return p.src.Get() }

// client is built per call so a rotated ANTHROPIC_API_KEY takes effect on the
// next request without a restart.
func (p *Filter) client() *anthropic.Client {
	c := anthropic.NewClient(option.WithAPIKey(p.cfg().LLM.APIKey))
	return &c
}
