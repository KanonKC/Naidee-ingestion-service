package llmcall

// Result values written to llm_call_logs.result. The first four mirror the
// Message Batches result types; parse_failed means the request succeeded but
// the answer could not be used.
const (
	ResultSucceeded   = "succeeded"
	ResultErrored     = "errored"
	ResultCanceled    = "canceled"
	ResultExpired     = "expired"
	ResultParseFailed = "parse_failed"
	ResultMissing     = "missing"
)

// CreateLLMCall is one row of llm_call_logs: one post, one model request.
type CreateLLMCall struct {
	Step         string
	RunID        int64
	RawPostID    int64
	Provider     string
	Model        string
	BatchID      *string
	CustomID     *string
	PromptHash   *string
	Request      any
	ResponseRaw  *string
	ResponseText *string
	Parsed       any
	Result       string
	Error        *string
	InputTokens  *int64
	OutputTokens *int64
	LatencyMs    *int64
}
