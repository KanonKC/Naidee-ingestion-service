// Package typesafe talks to TypeSafe's System One API (the Jev models).
//
// There is no Go SDK, so this is a small hand-rolled client over net/http
// covering only what the filter needs: one POST to /v1/systemone with a state
// and a single noul question.
package typesafe

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"time"
)

// systemOneRequest is the body of POST /v1/systemone.
type systemOneRequest struct {
	Model     string              `json:"model"`
	State     any                 `json:"state"`
	Questions map[string]question `json:"questions"`
}

type question struct {
	Type         string            `json:"type"`
	Instructions string            `json:"instructions"`
	Criteria     map[string]string `json:"criteria,omitempty"`
}

type systemOneResponse struct {
	Model   string            `json:"model"`
	Answers map[string]answer `json:"answers"`
	Usage   struct {
		InputTokens  int64 `json:"input_tokens"`
		OutputTokens int64 `json:"output_tokens"`
	} `json:"usage"`

	// raw is the body exactly as received, for the admin call log.
	raw string
}

type answer struct {
	Type string   `json:"type"`
	Noul *float64 `json:"noul"`
}

// apiError is a non-2xx answer. Retryable is decided once, here, so the retry
// loop does not have to know which status codes mean what.
type apiError struct {
	Status int
	Body   string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("typesafe api returned %d: %s", e.Status, e.Body)
}

// retryable: 429 (rate limit) and 529 (overloaded) are the two the docs name.
// Other 5xx are treated the same, since a gateway hiccup is not the post's fault.
func (e *apiError) retryable() bool {
	return e.Status == http.StatusTooManyRequests || e.Status >= 500
}

// errorBodyLimit keeps a long error page out of the logs.
const errorBodyLimit = 500

type client struct {
	http       *http.Client
	baseURL    string
	apiKey     string
	maxRetries int
	// backoff returns how long to wait before retry n (0-based). A field so
	// tests do not have to sleep through real backoff.
	backoff func(attempt int) time.Duration
}

func defaultBackoff(attempt int) time.Duration {
	// 0.5s, 1s, 2s, 4s ... capped at 30s, with jitter so a burst of 429s does
	// not come back in lockstep.
	base := 500 * time.Millisecond << attempt
	if base > 30*time.Second || base <= 0 {
		base = 30 * time.Second
	}
	return base/2 + rand.N(base/2)
}

// systemOne sends one request, retrying what is worth retrying.
func (c *client) systemOne(ctx context.Context, req systemOneRequest) (*systemOneResponse, error) {
	body, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("encode systemone request: %w", err)
	}

	var lastErr error
	for attempt := 0; attempt <= c.maxRetries; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return nil, errors.Join(ctx.Err(), lastErr)
			case <-time.After(c.backoff(attempt - 1)):
			}
		}

		resp, err := c.do(ctx, body)
		if err == nil {
			return resp, nil
		}
		lastErr = err

		if ctx.Err() != nil {
			return nil, err
		}
		var apiErr *apiError
		if errors.As(err, &apiErr) && !apiErr.retryable() {
			return nil, err
		}
	}
	return nil, fmt.Errorf("gave up after %d attempts: %w", c.maxRetries+1, lastErr)
}

func (c *client) do(ctx context.Context, body []byte) (*systemOneResponse, error) {
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.baseURL, "/")+"/v1/systemone", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build systemone request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.apiKey)
	httpReq.Header.Set("Content-Type", "application/json")

	httpResp, err := c.http.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("call systemone: %w", err)
	}
	defer httpResp.Body.Close()

	raw, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return nil, fmt.Errorf("read systemone response: %w", err)
	}

	if httpResp.StatusCode < 200 || httpResp.StatusCode > 299 {
		text := string(raw)
		if len(text) > errorBodyLimit {
			text = text[:errorBodyLimit] + "…"
		}
		return nil, &apiError{Status: httpResp.StatusCode, Body: text}
	}

	var out systemOneResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return nil, fmt.Errorf("decode systemone response: %w", err)
	}
	out.raw = string(raw)
	return &out, nil
}
