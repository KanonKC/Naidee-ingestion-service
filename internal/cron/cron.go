package cron

import (
	"context"
	"fmt"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/services/filter"
	"event/ingestion-service/internal/services/ingestion"
	"event/ingestion-service/internal/services/processing"

	robfigcron "github.com/robfig/cron/v3"
)

// IngestionCron owns the ingestion job's schedule. It mirrors the TbCron class in blaze-backend.
type IngestionCron struct {
	cfg              *config.Configurations
	ingestionService *ingestion.Service
	logger           *logging.TLogger
	scheduler        *robfigcron.Cron
}

func New(cfg *config.Configurations, ingestionService *ingestion.Service) *IngestionCron {
	return &IngestionCron{
		cfg:              cfg,
		ingestionService: ingestionService,
		logger:           logging.New(logging.LayerCron),
	}
}

// Run registers the ingestion job and starts the scheduler.
func (t *IngestionCron) Run(ctx context.Context) error {
	logger := t.logger.SetContext("cron.ingestion.run")

	location, err := time.LoadLocation("Asia/Bangkok")
	if err != nil {
		return fmt.Errorf("load Asia/Bangkok timezone: %w", err)
	}

	t.scheduler = robfigcron.New(robfigcron.WithLocation(location))

	// Instagram ingestion job
	if _, err := t.scheduler.AddFunc(t.cfg.IngestionCron.Schedule, func() {
		if _, err := t.ingestionService.Run(ctx); err != nil {
			logger.Error(logging.Meta{Message: "Scheduled ingestion run failed", Error: err})
		}
	}); err != nil {
		return fmt.Errorf("register ingestion job with schedule %q: %w", t.cfg.IngestionCron.Schedule, err)
	}

	t.scheduler.Start()
	logger.Info(logging.Meta{
		Message: "Scheduler started",
		Data:    map[string]any{"schedule": t.cfg.IngestionCron.Schedule, "timezone": "Asia/Bangkok", "concurrency": t.cfg.IngestionCron.WorkerConcurrency},
	})

	if t.cfg.IngestionCron.RunOnStartup {
		logger.Info(logging.Meta{Message: "RUN_ON_STARTUP is set, triggering an immediate run"})
		go func() {
			if _, err := t.ingestionService.Run(ctx); err != nil {
				logger.Error(logging.Meta{Message: "Startup ingestion run failed", Error: err})
			}
		}()
	}

	return nil
}

// Stop halts the scheduler and waits for a job already in flight to finish.
func (t *IngestionCron) Stop(ctx context.Context) {
	if t.scheduler == nil {
		return
	}
	stopCtx := t.scheduler.Stop()
	select {
	case <-stopCtx.Done():
	case <-ctx.Done():
	}
}

// ProcessingCron owns the processing job's schedule. It mirrors the TbCron class in blaze-backend.
type ProcessingCron struct {
	cfg               *config.Configurations
	processingService *processing.Service
	logger            *logging.TLogger
	scheduler         *robfigcron.Cron
}

func NewProcessing(cfg *config.Configurations, processingService *processing.Service) *ProcessingCron {
	return &ProcessingCron{
		cfg:               cfg,
		processingService: processingService,
		logger:            logging.New(logging.LayerCron),
	}
}

// Run registers the processing job and starts the scheduler.
func (t *ProcessingCron) Run(ctx context.Context) error {
	logger := t.logger.SetContext("cron.processing.run")

	location, err := time.LoadLocation("Asia/Bangkok")
	if err != nil {
		return fmt.Errorf("load Asia/Bangkok timezone: %w", err)
	}

	t.scheduler = robfigcron.New(robfigcron.WithLocation(location))

	// The tick fires every thirty minutes but a run can poll a batch for up to
	// two hours. Service.Run skips itself when a run is already in flight, so
	// the ticks that land during a long batch are no-ops rather than duplicates.
	if _, err := t.scheduler.AddFunc(t.cfg.ProcessingCron.Schedule, func() {
		if _, err := t.processingService.Run(ctx); err != nil {
			logger.Error(logging.Meta{Message: "Scheduled processing run failed", Error: err})
		}
	}); err != nil {
		return fmt.Errorf("register processing job with schedule %q: %w", t.cfg.ProcessingCron.Schedule, err)
	}

	t.scheduler.Start()
	logger.Info(logging.Meta{
		Message: "Scheduler started",
		Data:    map[string]any{"schedule": t.cfg.ProcessingCron.Schedule, "timezone": "Asia/Bangkok"},
	})

	if t.cfg.ProcessingCron.RunOnStartup {
		logger.Info(logging.Meta{Message: "RUN_ON_STARTUP is set, triggering an immediate run"})
		go func() {
			if _, err := t.processingService.Run(ctx); err != nil {
				logger.Error(logging.Meta{Message: "Startup processing run failed", Error: err})
			}
		}()
	}

	return nil
}

// Stop halts the scheduler and waits for a job already in flight to finish.
func (t *ProcessingCron) Stop(ctx context.Context) {
	if t.scheduler == nil {
		return
	}
	stopCtx := t.scheduler.Stop()
	select {
	case <-stopCtx.Done():
	case <-ctx.Done():
	}
}

// FilterCron owns the filter job's schedule — the is_event gate that runs ahead
// of processing.
type FilterCron struct {
	cfg           *config.Configurations
	filterService *filter.Service
	logger        *logging.TLogger
	scheduler     *robfigcron.Cron
}

func NewFilter(cfg *config.Configurations, filterService *filter.Service) *FilterCron {
	return &FilterCron{
		cfg:           cfg,
		filterService: filterService,
		logger:        logging.New(logging.LayerCron),
	}
}

// Run registers the filter job and starts the scheduler.
func (t *FilterCron) Run(ctx context.Context) error {
	logger := t.logger.SetContext("cron.filter.run")

	location, err := time.LoadLocation("Asia/Bangkok")
	if err != nil {
		return fmt.Errorf("load Asia/Bangkok timezone: %w", err)
	}

	t.scheduler = robfigcron.New(robfigcron.WithLocation(location))

	// Ticks faster than processing because this is the gate everything else
	// queues behind. Service.Run skips itself when a run is already in flight,
	// so the ticks that land during a long batch are no-ops rather than
	// duplicates.
	if _, err := t.scheduler.AddFunc(t.cfg.FilterCron.Schedule, func() {
		if _, err := t.filterService.Run(ctx); err != nil {
			logger.Error(logging.Meta{Message: "Scheduled filter run failed", Error: err})
		}
	}); err != nil {
		return fmt.Errorf("register filter job with schedule %q: %w", t.cfg.FilterCron.Schedule, err)
	}

	t.scheduler.Start()
	logger.Info(logging.Meta{
		Message: "Scheduler started",
		Data:    map[string]any{"schedule": t.cfg.FilterCron.Schedule, "timezone": "Asia/Bangkok"},
	})

	if t.cfg.FilterCron.RunOnStartup {
		logger.Info(logging.Meta{Message: "RUN_ON_STARTUP is set, triggering an immediate run"})
		go func() {
			if _, err := t.filterService.Run(ctx); err != nil {
				logger.Error(logging.Meta{Message: "Startup filter run failed", Error: err})
			}
		}()
	}

	return nil
}

// Stop halts the scheduler and waits for a job already in flight to finish.
func (t *FilterCron) Stop(ctx context.Context) {
	if t.scheduler == nil {
		return
	}
	stopCtx := t.scheduler.Stop()
	select {
	case <-stopCtx.Done():
	case <-ctx.Done():
	}
}
