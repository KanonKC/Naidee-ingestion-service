// Package llmcall persists every model request the pipeline makes, with its
// raw response, to llm_call_logs, and each system prompt version to
// llm_prompts. The admin page reads both.
package llmcall

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"event/ingestion-service/internal/logging"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	db     *pgxpool.Pool
	logger *logging.TLogger
}

func NewRepository(db *pgxpool.Pool) *Repository {
	return &Repository{db: db, logger: logging.New(logging.LayerRepository)}
}

// EnsurePrompt stores a system prompt body under its hash once.
func (r *Repository) EnsurePrompt(ctx context.Context, hash, step, body string) error {
	logger := r.logger.SetContext("repository.llmCall.ensurePrompt", logging.SetContextOptions{Silent: true})

	const query = `
		INSERT INTO llm_prompts (hash, step, body)
		VALUES ($1, $2, $3)
		ON CONFLICT (hash) DO NOTHING`

	if _, err := r.db.Exec(ctx, query, hash, step, body); err != nil {
		logger.Error(logging.Meta{Message: "Failed to store prompt", Data: map[string]any{"hash": hash}, Error: err})
		return fmt.Errorf("ensure llm_prompt: %w", err)
	}
	return nil
}

// InsertMany writes call rows in one round trip.
func (r *Repository) InsertMany(ctx context.Context, calls []CreateLLMCall) error {
	logger := r.logger.SetContext("repository.llmCall.insertMany", logging.SetContextOptions{Silent: true})

	if len(calls) == 0 {
		return nil
	}

	const query = `
		INSERT INTO llm_call_logs (
			step, run_id, raw_post_id, provider, model, batch_id, custom_id, prompt_hash,
			request, response_raw, response_text, parsed, result, error,
			input_tokens, output_tokens, latency_ms
		) VALUES (
			$1, $2, $3, $4, $5, $6, $7, $8,
			$9::jsonb, $10::jsonb, $11, $12::jsonb, $13, $14,
			$15, $16, $17
		)`

	batch := &pgx.Batch{}
	for _, call := range calls {
		batch.Queue(query,
			call.Step, call.RunID, call.RawPostID, call.Provider, call.Model, call.BatchID, call.CustomID, call.PromptHash,
			encode(call.Request), validJSON(call.ResponseRaw), call.ResponseText, encode(call.Parsed), call.Result, call.Error,
			call.InputTokens, call.OutputTokens, call.LatencyMs,
		)
	}

	if err := r.db.SendBatch(ctx, batch).Close(); err != nil {
		logger.Error(logging.Meta{Message: "Failed to write llm call logs", Data: map[string]any{"calls": len(calls)}, Error: err})
		return fmt.Errorf("insert llm_call_logs: %w", err)
	}
	return nil
}

// DeleteOlderThan enforces the retention window and returns how many rows went.
func (r *Repository) DeleteOlderThan(ctx context.Context, cutoff time.Time) (int64, error) {
	logger := r.logger.SetContext("repository.llmCall.deleteOlderThan", logging.SetContextOptions{Silent: true})

	tag, err := r.db.Exec(ctx, `DELETE FROM llm_call_logs WHERE created_at < $1`, cutoff)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to prune llm call logs", Error: err})
		return 0, fmt.Errorf("prune llm_call_logs: %w", err)
	}
	return tag.RowsAffected(), nil
}

func encode(value any) *string {
	if value == nil {
		return nil
	}
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	text := string(encoded)
	return &text
}

// validJSON keeps a raw response that is not valid JSON from failing the
// whole insert: it is stored wrapped as a JSON string instead.
func validJSON(raw *string) *string {
	if raw == nil || *raw == "" {
		return nil
	}
	if json.Valid([]byte(*raw)) {
		return raw
	}
	wrapped, _ := json.Marshal(*raw)
	text := string(wrapped)
	return &text
}
