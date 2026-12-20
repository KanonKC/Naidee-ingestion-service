package ingestion

import (
	"context"
	"encoding/json"
	stderrors "errors"
	"net/http"
	"strconv"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/controllers"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/runmeta"
	ingestionservice "event/ingestion-service/internal/services/ingestion"
)

// manualRunTimeout bounds a manually triggered run so a wedged one cannot hold
// the service's single run slot forever.
const manualRunTimeout = 15 * time.Minute

type Controller struct {
	src              config.Source
	ingestionService *ingestionservice.Service
	logger           *logging.TLogger

	// baseCtx is the application context. A triggered run has to outlive the
	// request that started it, so it cannot hang off r.Context() — but it must
	// still be cancelled on shutdown, which r.Context() would not give us either.
	baseCtx context.Context
}

func NewController(baseCtx context.Context, cfg config.Source, ingestionService *ingestionservice.Service) *Controller {
	return &Controller{
		src:              cfg,
		ingestionService: ingestionService,
		logger:           logging.New(logging.LayerController),
		baseCtx:          baseCtx,
	}
}

// Trigger backs POST /api/v1/admin/ingestion/trigger — a manual run, for when
// waiting up to six hours for the next cron tick is not an option.
//
// It acknowledges and runs in the background by default. Pass ?wait=true to
// block until the run finishes and get the counters back, which is what makes
// the idempotency check ("run twice, posts_new must be 0") easy to verify.
//
// ?post_limit=N caps how many recent posts are pulled per page/account,
// overriding IG_MEDIA_LIMIT (default 25) for just this run. Omit it (or pass
// 0) to use the configured default.
func (c *Controller) Trigger(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.ingestion.trigger")

	if !controllers.AuthenticateAdmin(r, c.cfg()) {
		logger.Warn(logging.Meta{Message: "Invalid admin key"})
		respond(w, logger, http.StatusUnauthorized, errorResponse{Message: "Invalid admin key"})
		return
	}

	postLimit, err := parsePostLimit(r)
	if err != nil {
		respond(w, logger, http.StatusBadRequest, errorResponse{Message: err.Error()})
		return
	}

	if r.URL.Query().Get("wait") == "true" {
		c.triggerAndWait(w, r, logger, postLimit)
		return
	}

	logger.Info(logging.Meta{Message: "Manual ingestion trigger received", Data: map[string]any{"mode": "async", "post_limit": postLimit}})

	runID, started, err := c.ingestionService.TriggerAsync(runmeta.WithManual(c.baseCtx, controllers.AdminActor(r)), postLimit)
	if stderrors.Is(err, ingestionservice.ErrInvalidPostLimit) {
		respond(w, logger, http.StatusBadRequest, errorResponse{Message: err.Error()})
		return
	}
	if err != nil {
		logger.Error(logging.Meta{Message: "Manual ingestion run could not start", Error: err})
		respond(w, logger, http.StatusInternalServerError, errorResponse{Message: "Ingestion run could not start"})
		return
	}
	if !started {
		respond(w, logger, http.StatusConflict, conflictResponse{Message: "An ingestion run is already in progress", RunID: runID})
		return
	}

	respond(w, logger, http.StatusAccepted, acceptedResponse{
		RunID:   runID,
		Status:  "accepted",
		Message: "Ingestion run started. Watch the ingestion_runs table or the logs for the outcome.",
	})
}

func (c *Controller) triggerAndWait(w http.ResponseWriter, r *http.Request, logger *logging.TLogger, postLimit int) {
	logger.Info(logging.Meta{Message: "Manual ingestion trigger received", Data: map[string]any{"mode": "wait", "post_limit": postLimit}})

	// The server's write timeout is sized for the health endpoint, so extend the
	// deadline for this one response rather than loosening it service-wide.
	if err := http.NewResponseController(w).SetWriteDeadline(time.Now().Add(manualRunTimeout + time.Minute)); err != nil {
		logger.Warn(logging.Meta{Message: "Could not extend the write deadline for a synchronous run", Error: err})
	}

	runCtx, cancel := context.WithTimeout(runmeta.WithManual(c.baseCtx, controllers.AdminActor(r)), manualRunTimeout)
	defer cancel()

	summary, err := c.ingestionService.RunWithLimit(runCtx, postLimit)

	switch {
	case summary == nil && err == nil:
		respond(w, logger, http.StatusConflict, errorResponse{Message: "An ingestion run is already in progress"})

	case summary == nil:
		// The run never got off the ground — the database was unreachable.
		logger.Error(logging.Meta{Message: "Manual ingestion run could not start", Error: err})
		respond(w, logger, http.StatusInternalServerError, errorResponse{Message: "Ingestion run could not start"})

	default:
		// The run completed. A fatal error is not an HTTP failure: it is a
		// finished run whose status says `failed`, and the counters still matter.
		respond(w, logger, http.StatusOK, summary)
	}
}

// GetRun backs GET /api/v1/admin/ingestion/runs/{id}. It reads ingestion_runs
// directly — the caller polls our table, never Instagram.
func (c *Controller) GetRun(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.ingestion.getRun", logging.SetContextOptions{Silent: true})

	if !controllers.AuthenticateAdmin(r, c.cfg()) {
		logger.Warn(logging.Meta{Message: "Invalid admin key"})
		respond(w, logger, http.StatusUnauthorized, errorResponse{Message: "Invalid admin key"})
		return
	}

	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		respond(w, logger, http.StatusBadRequest, errorResponse{Message: "run id must be an integer"})
		return
	}

	run, err := c.ingestionService.GetRun(r.Context(), id)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to read ingestion run", Data: map[string]any{"run_id": id}, Error: err})
		respond(w, logger, http.StatusInternalServerError, errorResponse{Message: "Could not read the ingestion run"})
		return
	}
	if run == nil {
		respond(w, logger, http.StatusNotFound, errorResponse{Message: "Ingestion run not found"})
		return
	}

	respond(w, logger, http.StatusOK, run)
}

// parsePostLimit reads ?post_limit=N — how many recent posts to pull per
// source, overriding IG_MEDIA_LIMIT for just this run. A missing or empty
// value means "use the configured default" (0). A present-but-non-numeric or
// non-positive value is a 400, not a silent fallback.
func parsePostLimit(r *http.Request) (int, error) {
	raw := r.URL.Query().Get("post_limit")
	if raw == "" {
		return 0, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 {
		return 0, stderrors.New("post_limit must be a positive integer")
	}
	return limit, nil
}

func respond(w http.ResponseWriter, logger *logging.TLogger, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		logger.Error(logging.Meta{Message: "Failed to write response", Error: err})
	}
}

// cfg is the configuration in force right now. Read it at the point of use:
// admin-edited values can change between runs.
func (c *Controller) cfg() *config.Configurations { return c.src.Get() }
