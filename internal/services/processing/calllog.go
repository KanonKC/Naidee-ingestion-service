package processing

import (
	"context"
	"strconv"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/repositories/igrawpost"
	"event/ingestion-service/internal/repositories/llmcall"
)

// CallLogRepository stores every model request and its raw response for the
// admin page. Optional: when unset (tests, or a deploy without the table),
// runs behave exactly as before.
type CallLogRepository interface {
	EnsurePrompt(ctx context.Context, hash, step, body string) error
	InsertMany(ctx context.Context, calls []llmcall.CreateLLMCall) error
}

// SetCallLog turns on call logging.
func (s *Service) SetCallLog(repo CallLogRepository) { s.callLog = repo }

// recordCalls writes one llm_call_logs row per submitted post. A logging
// failure is a warning, never a failed run: verdicts are already stored.
func (s *Service) recordCalls(
	ctx context.Context,
	logger *logging.TLogger,
	runID int64,
	batchID string,
	posts []igrawpost.UnprocessedPost,
	results []claude.ExtractionResult,
) {
	if s.callLog == nil {
		return
	}

	prompt := claude.ExtractionPrompt()
	if err := s.callLog.EnsurePrompt(ctx, prompt.Hash, "processing", prompt.Body); err != nil {
		logger.Warn(logging.Meta{Message: "Failed to store extraction prompt for call log", Error: err})
	}

	cfg := s.cfg()
	byID := make(map[int64]claude.ExtractionResult, len(results))
	for _, result := range results {
		byID[result.RawPostID] = result
	}

	calls := make([]llmcall.CreateLLMCall, 0, len(posts))
	for _, post := range posts {
		customID := formatID(post.ID)
		call := llmcall.CreateLLMCall{
			Step:       "processing",
			RunID:      runID,
			RawPostID:  post.ID,
			Provider:   "claude",
			Model:      cfg.LLM.Model,
			BatchID:    &batchID,
			CustomID:   &customID,
			PromptHash: &prompt.Hash,
			Request: map[string]any{
				"model":        cfg.LLM.Model,
				"max_tokens":   cfg.LLM.MaxTokens,
				"user_message": claude.UserMessage(post.PostedAt, post.Caption),
			},
		}

		result, ok := byID[post.ID]
		if !ok {
			call.Result = llmcall.ResultMissing
			message := "batch returned no result for this post"
			call.Error = &message
			calls = append(calls, call)
			continue
		}

		applyCallInfo(&call, result.Call, result.Error)
		if result.Error == nil {
			call.Parsed = parsedExtraction(result)
		}
		calls = append(calls, call)
	}

	if err := s.callLog.InsertMany(ctx, calls); err != nil {
		logger.Warn(logging.Meta{Message: "Failed to write processing call logs", Data: map[string]any{"calls": len(calls)}, Error: err})
	}
}

func applyCallInfo(call *llmcall.CreateLLMCall, info claude.CallInfo, resultErr error) {
	if info.Model != "" {
		call.Model = info.Model
	}
	if info.Raw != "" {
		raw := info.Raw
		call.ResponseRaw = &raw
	}
	if info.Text != "" {
		text := info.Text
		call.ResponseText = &text
	}
	if info.ResultType == llmcall.ResultSucceeded {
		in, out := info.InputTokens, info.OutputTokens
		call.InputTokens, call.OutputTokens = &in, &out
	}

	switch {
	case resultErr == nil:
		call.Result = llmcall.ResultSucceeded
	case info.ResultType == llmcall.ResultSucceeded:
		call.Result = llmcall.ResultParseFailed
	case info.ResultType != "":
		call.Result = info.ResultType
	default:
		call.Result = llmcall.ResultErrored
	}
	if resultErr != nil {
		message := resultErr.Error()
		call.Error = &message
	}
}

func formatID(id int64) string { return strconv.FormatInt(id, 10) }

// parsedExtraction is the result as the pipeline understood it, after
// normalisation (categories filtered, dates parsed, prices sanitised). Shown
// next to the raw answer so a wrong event can be traced to model or parser.
func parsedExtraction(result claude.ExtractionResult) map[string]any {
	return map[string]any{
		"is_event":         result.IsEvent,
		"confidence":       result.Confidence,
		"title":            result.Title,
		"venue_name":       result.VenueName,
		"venue_name_th":    result.VenueNameTH,
		"address_detail":   result.AddressDetail,
		"start_date":       result.StartDate,
		"end_date":         result.EndDate,
		"start_time_known": result.StartTimeKnown,
		"end_time_known":   result.EndTimeKnown,
		"price_text":       result.PriceText,
		"price_min":        result.PriceMin,
		"price_max":        result.PriceMax,
		"categories":       result.Categories,
		"tags":             result.Tags,
		"registration_url": result.RegistrationURL,
	}
}
