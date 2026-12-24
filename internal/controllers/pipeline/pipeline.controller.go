// Package pipeline serves the admin routes that are not about one job: Run
// all, scheduler status, and the live configuration.
package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/controllers"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/runmeta"
	pipelineservice "event/ingestion-service/internal/services/pipeline"
)

// Reloader is the config runtime, plus whatever must react to a change.
type Reloader interface {
	Reload(ctx context.Context) error
	Status() config.Status
	SealedEnvValue(name string) (sealed string, ok bool, err error)
}

type Controller struct {
	src             config.Source
	pipelineService *pipelineservice.Service
	reloader        Reloader
	logger          *logging.TLogger
	baseCtx         context.Context
}

func NewController(baseCtx context.Context, cfg config.Source, pipelineService *pipelineservice.Service, reloader Reloader) *Controller {
	return &Controller{
		src:             cfg,
		pipelineService: pipelineService,
		reloader:        reloader,
		logger:          logging.New(logging.LayerController),
		baseCtx:         baseCtx,
	}
}

// RunAll backs POST /api/v1/admin/pipeline/run-all.
func (c *Controller) RunAll(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.pipeline.runAll")
	if !c.authenticate(w, r, logger) {
		return
	}

	if !c.pipelineService.RunAll(runmeta.WithManual(c.baseCtx, controllers.AdminActor(r))) {
		respond(w, logger, http.StatusConflict, map[string]string{"error": "a Run all is already in progress"})
		return
	}
	respond(w, logger, http.StatusAccepted, map[string]string{"status": "started"})
}

// Status backs GET /api/v1/admin/pipeline/status.
func (c *Controller) Status(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.pipeline.status", logging.SetContextOptions{Silent: true})
	if !c.authenticate(w, r, logger) {
		return
	}
	respond(w, logger, http.StatusOK, c.pipelineService.Status())
}

// ConfigStatus backs GET /api/v1/admin/config/status: every editable key,
// where its value comes from, secrets masked.
func (c *Controller) ConfigStatus(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.pipeline.configStatus", logging.SetContextOptions{Silent: true})
	if !c.authenticate(w, r, logger) {
		return
	}
	respond(w, logger, http.StatusOK, c.reloader.Status())
}

// ReloadConfig backs POST /api/v1/admin/config/reload. core-api calls it
// right after an admin saves, so a change is live in seconds rather than at
// the next periodic refresh. A rejected configuration answers 422 with the
// reason; the previous one stays in force.
func (c *Controller) ReloadConfig(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.pipeline.reloadConfig")
	if !c.authenticate(w, r, logger) {
		return
	}
	if err := c.reloader.Reload(r.Context()); err != nil {
		logger.Warn(logging.Meta{Message: "Config reload rejected", Error: err})
		respond(w, logger, http.StatusUnprocessableEntity, map[string]any{"error": err.Error(), "status": c.reloader.Status()})
		return
	}
	respond(w, logger, http.StatusOK, c.reloader.Status())
}

// SealedSecret backs POST /api/v1/admin/config/secrets/{key}/sealed: the env
// value of one secret, encrypted with the CONFIG_ENCRYPTION_KEY both services
// share. core-api decrypts it for an admin who confirmed a reveal, and writes
// the audit row. The value is never logged here, sealed or not.
func (c *Controller) SealedSecret(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.pipeline.sealedSecret", logging.SetContextOptions{Silent: true})
	if !c.authenticate(w, r, logger) {
		return
	}
	key := r.PathValue("key")
	sealed, ok, err := c.reloader.SealedEnvValue(key)
	if errors.Is(err, config.ErrNotSecret) {
		respond(w, logger, http.StatusBadRequest, map[string]string{"error": "not a secret setting"})
		return
	}
	if err != nil {
		logger.Warn(logging.Meta{Message: "Could not seal env secret", Data: map[string]any{"key": key}, Error: err})
		respond(w, logger, http.StatusConflict, map[string]string{"error": err.Error()})
		return
	}
	logger.Info(logging.Meta{Message: "Env secret handed to core-api for a reveal", Data: map[string]any{"key": key, "actor": controllers.AdminActor(r), "set": ok}})
	w.Header().Set("Cache-Control", "no-store")
	respond(w, logger, http.StatusOK, map[string]any{"set": ok, "sealed": sealed})
}

func (c *Controller) authenticate(w http.ResponseWriter, r *http.Request, logger *logging.TLogger) bool {
	if controllers.AuthenticateAdmin(r, c.src.Get()) {
		return true
	}
	logger.Warn(logging.Meta{Message: "Invalid admin key"})
	respond(w, logger, http.StatusUnauthorized, map[string]string{"error": "invalid admin key"})
	return false
}

func respond(w http.ResponseWriter, logger *logging.TLogger, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		logger.Error(logging.Meta{Message: "Failed to encode response", Error: err})
	}
}
