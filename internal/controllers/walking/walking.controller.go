package walking

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/controllers"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/runmeta"
	transitservice "event/ingestion-service/internal/services/transit"
)

type Controller struct {
	src          config.Source
	recalculator *transitservice.Recalculator
	logger       *logging.TLogger

	// baseCtx is the application context: a triggered run outlives the
	// request that started it, but is still cancelled on shutdown.
	baseCtx context.Context
}

func NewController(baseCtx context.Context, cfg config.Source, recalculator *transitservice.Recalculator) *Controller {
	return &Controller{
		src:          cfg,
		recalculator: recalculator,
		logger:       logging.New(logging.LayerController),
		baseCtx:      baseCtx,
	}
}

// Trigger backs POST /api/v1/admin/walking/trigger: recompute the walk from
// every venue to its nearest stations now. It answers immediately; the caller
// polls GET /api/v1/admin/walking/runs/{id}.
func (c *Controller) Trigger(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.walking.trigger")

	if !controllers.AuthenticateAdmin(r, c.cfg()) {
		logger.Warn(logging.Meta{Message: "Invalid admin key"})
		respond(w, logger, http.StatusUnauthorized, errorResponse{Error: "invalid admin key"})
		return
	}

	runID, started, err := c.recalculator.Trigger(runmeta.WithManual(c.baseCtx, controllers.AdminActor(r)))
	if err != nil {
		logger.Error(logging.Meta{Message: "Walking recalculation could not start", Error: err})
		respond(w, logger, http.StatusInternalServerError, errorResponse{Error: "walking recalculation could not start"})
		return
	}
	if !started {
		respond(w, logger, http.StatusConflict, conflictResponse{Error: "a walking recalculation is already in progress", RunID: runID})
		return
	}

	logger.Info(logging.Meta{Message: "Walking recalculation started", Data: map[string]any{"run_id": runID}})
	respond(w, logger, http.StatusAccepted, startedResponse{RunID: runID, Status: "started"})
}

// GetRun backs GET /api/v1/admin/walking/runs/{id}, straight from walking_runs.
func (c *Controller) GetRun(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.walking.getRun", logging.SetContextOptions{Silent: true})

	if !controllers.AuthenticateAdmin(r, c.cfg()) {
		logger.Warn(logging.Meta{Message: "Invalid admin key"})
		respond(w, logger, http.StatusUnauthorized, errorResponse{Error: "invalid admin key"})
		return
	}

	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		respond(w, logger, http.StatusBadRequest, errorResponse{Error: "run id must be an integer"})
		return
	}

	run, err := c.recalculator.GetRun(r.Context(), id)
	if err != nil {
		respond(w, logger, http.StatusInternalServerError, errorResponse{Error: "could not read the walking run"})
		return
	}
	if run == nil {
		respond(w, logger, http.StatusNotFound, errorResponse{Error: "walking run not found"})
		return
	}
	respond(w, logger, http.StatusOK, run)
}

func respond(w http.ResponseWriter, logger *logging.TLogger, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		logger.Error(logging.Meta{Message: "Failed to write response", Error: err})
	}
}

func (c *Controller) cfg() *config.Configurations { return c.src.Get() }
