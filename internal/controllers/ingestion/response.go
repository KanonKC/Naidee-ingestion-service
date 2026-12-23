package ingestion

type acceptedResponse struct {
	RunID   int64  `json:"run_id"`
	Status  string `json:"status"`
	Message string `json:"message"`
}

type errorResponse struct {
	Message string `json:"message"`
}

type conflictResponse struct {
	Message string `json:"message"`
	RunID   int64  `json:"run_id"`
}
