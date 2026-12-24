package claude

import (
	"crypto/sha256"
	"encoding/hex"
	"time"

	"github.com/anthropics/anthropic-sdk-go"
)

// CallInfo is what the admin page shows for one batch request: the raw result
// line exactly as Anthropic returned it, the model's text, and token usage.
// It is filled for every result, errored ones included.
type CallInfo struct {
	// ResultType is the batch result type: succeeded, errored, canceled, expired.
	ResultType   string
	Raw          string
	Text         string
	Model        string
	InputTokens  int64
	OutputTokens int64

	// Set only by a backend other than Claude, which cannot be described from
	// the Claude settings: who answered, the request it was sent, and its prompt.
	Provider string
	Request  any
	Prompt   *Prompt
}

func callInfo(entry anthropic.MessageBatchIndividualResponse) CallInfo {
	info := CallInfo{
		ResultType: string(entry.Result.Type),
		Raw:        entry.RawJSON(),
	}
	if entry.Result.Type == "succeeded" {
		info.Text = messageText(entry.Result.Message)
		info.Model = string(entry.Result.Message.Model)
		info.InputTokens = entry.Result.Message.Usage.InputTokens
		info.OutputTokens = entry.Result.Message.Usage.OutputTokens
	}
	return info
}

// Prompt is a system prompt and its content hash. Call logs store the hash,
// and llm_prompts stores each body once, so it is always possible to tell
// which prompt version produced a given answer.
type Prompt struct {
	Hash string
	Body string
}

// NewPrompt hashes a prompt body.
func NewPrompt(body string) Prompt {
	sum := sha256.Sum256([]byte(body))
	return Prompt{Hash: hex.EncodeToString(sum[:])[:16], Body: body}
}

var (
	extractionPrompt = NewPrompt(systemPrompt)
	filterPrompt     = NewPrompt(filterSystemPrompt)
)

// ExtractionPrompt is the system prompt the processing batch runs with.
func ExtractionPrompt() Prompt { return extractionPrompt }

// FilterPrompt is the system prompt the is_event gate runs with.
func FilterPrompt() Prompt { return filterPrompt }

// UserMessage is the exact user turn sent for a post, so call logs can show
// the request as the model saw it.
func UserMessage(postedAt time.Time, caption string) string {
	return userMessage(postedAt.In(bangkokTZ).Format(time.RFC3339), caption)
}
