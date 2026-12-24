package filter

import (
	"context"
	"strconv"

	"event/ingestion-service/internal/config"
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
	posts []igrawpost.UnfilteredPost,
	results []claude.FilterResult,
) {
	if s.callLog == nil {
		return
	}

	stored := map[string]bool{}
	ensurePrompt := func(prompt claude.Prompt) {
		if stored[prompt.Hash] {
			return
		}
		stored[prompt.Hash] = true
		if err := s.callLog.EnsurePrompt(ctx, prompt.Hash, "filter", prompt.Body); err != nil {
			logger.Warn(logging.Meta{Message: "Failed to store filter prompt for call log", Error: err})
		}
	}

	cfg := s.cfg()
	byID := make(map[int64]claude.FilterResult, len(results))
	for _, result := range results {
		byID[result.RawPostID] = result
	}

	calls := make([]llmcall.CreateLLMCall, 0, len(posts))
	for _, post := range posts {
		customID := formatID(post.ID)
		result, ok := byID[post.ID]
		prompt := claude.FilterPrompt()
		if result.Call.Prompt != nil {
			prompt = *result.Call.Prompt
		}
		ensurePrompt(prompt)
		call := llmcall.CreateLLMCall{
			Step:       "filter",
			RunID:      runID,
			RawPostID:  post.ID,
			Provider:   config.FilterProviderClaude,
			Model:      cfg.LLM.FilterModel,
			BatchID:    &batchID,
			CustomID:   &customID,
			PromptHash: &prompt.Hash,
			Request: map[string]any{
				"model":        cfg.LLM.FilterModel,
				"max_tokens":   cfg.LLM.FilterMaxTokens,
				"user_message": claude.UserMessage(post.PostedAt, post.Caption),
			},
		}

		if result.Call.Provider != "" {
			call.Provider = result.Call.Provider
			call.Request = result.Call.Request
		}

		if !ok {
			call.Result = llmcall.ResultMissing
			message := "batch returned no result for this post"
			call.Error = &message
			calls = append(calls, call)
			continue
		}

		applyCallInfo(&call, result.Call, result.Error)
		if result.Error == nil {
			call.Parsed = map[string]any{"is_event": result.IsEvent}
		}
		calls = append(calls, call)
	}

	if err := s.callLog.InsertMany(ctx, calls); err != nil {
		logger.Warn(logging.Meta{Message: "Failed to write filter call logs", Data: map[string]any{"calls": len(calls)}, Error: err})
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
