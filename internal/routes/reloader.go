package routes

import (
	"context"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
)

type scheduleSyncer interface {
	Sync() (bool, error)
}

// configReloader reloads the configuration and moves the cron jobs onto any
// schedule an admin changed. Both the periodic refresh and the reload endpoint
// go through it, so the two can never disagree.
type configReloader struct {
	runtime *config.Runtime
	crons   []scheduleSyncer
	// checkToken looks at the Instagram token in the background, so an admin who
	// saves a new one sees within seconds whether it works.
	checkToken func()
}

func (r *configReloader) Reload(ctx context.Context) error {
	logger := logging.New(logging.LayerOther).SetContext("routes.configReloader.reload", logging.SetContextOptions{Silent: true})

	if _, err := r.runtime.Reload(ctx); err != nil {
		return err
	}
	r.checkToken()
	for _, job := range r.crons {
		changed, err := job.Sync()
		if err != nil {
			// The new spec was validated on the way in, so this should not
			// happen; if it does the old schedule keeps running.
			logger.Error(logging.Meta{Message: "Failed to move a cron job to its new schedule", Error: err})
			continue
		}
		if changed {
			logger.Info(logging.Meta{Message: "Cron job rescheduled from admin config"})
		}
	}
	return nil
}

func (r *configReloader) SealedEnvValue(name string) (string, bool, error) {
	return r.runtime.SealedEnvValue(name)
}

func (r *configReloader) Status() config.Status { return r.runtime.Status() }
