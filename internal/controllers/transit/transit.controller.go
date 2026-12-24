package transit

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
	src            config.Source
	transitService *transitservice.Service
	logger         *logging.TLogger

	// baseCtx is the application context: a triggered refresh outlives the
	// request that started it, but is still cancelled on shutdown.
	baseCtx context.Context
}

func NewController(baseCtx context.Context, cfg config.Source, transitService *transitservice.Service) *Controller {
	return &Controller{
		src:            cfg,
		transitService: transitService,
		logger:         logging.New(logging.LayerController),
		baseCtx:        baseCtx,
	}
}

// TriggerRefresh backs POST /api/v1/admin/transit/trigger: pull the station
// list from OpenStreetMap now. It answers immediately, since Overpass can take
// up to two minutes; the caller polls GET /api/v1/admin/transit/runs/{id}.
func (c *Controller) TriggerRefresh(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.transit.triggerRefresh")

	if !controllers.AuthenticateAdmin(r, c.cfg()) {
		logger.Warn(logging.Meta{Message: "Invalid admin key"})
		respond(w, logger, http.StatusUnauthorized, errorResponse{Error: "invalid admin key"})
		return
	}

	runID, started, err := c.transitService.TriggerRefresh(runmeta.WithManual(c.baseCtx, controllers.AdminActor(r)))
	if err != nil {
		logger.Error(logging.Meta{Message: "Station refresh could not start", Error: err})
		respond(w, logger, http.StatusInternalServerError, errorResponse{Error: "station refresh could not start"})
		return
	}
	if !started {
		respond(w, logger, http.StatusConflict, conflictResponse{Error: "a station refresh is already in progress", RunID: runID})
		return
	}

	logger.Info(logging.Meta{Message: "Station refresh started", Data: map[string]any{"run_id": runID}})
	respond(w, logger, http.StatusAccepted, startedResponse{RunID: runID, Status: "started"})
}

// GetRun backs GET /api/v1/admin/transit/runs/{id}, straight from transit_runs.
func (c *Controller) GetRun(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.transit.getRun", logging.SetContextOptions{Silent: true})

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

	run, err := c.transitService.GetRun(r.Context(), id)
	if err != nil {
		respond(w, logger, http.StatusInternalServerError, errorResponse{Error: "could not read the transit run"})
		return
	}
	if run == nil {
		respond(w, logger, http.StatusNotFound, errorResponse{Error: "transit run not found"})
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
