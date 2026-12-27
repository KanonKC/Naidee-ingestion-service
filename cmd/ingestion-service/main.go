package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	// Embeds the tzdata database so Asia/Bangkok resolves on any base image,
	// including scratch containers and Windows dev machines.
	_ "time/tzdata"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/libs"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/repositories/appconfig"
	"event/ingestion-service/internal/repositories/llmcall"
	"event/ingestion-service/internal/repositories/runlog"
	"event/ingestion-service/internal/routes"
)

func main() {
	// The environment is checked first for what reaching the database needs.
	// The rest may come from admin config (app_configs), so the full check runs
	// once both are merged: a missing variable is still a boot failure with a
	// readable message, not a mystery at the first cron tick.
	cfg, err := config.LoadEnv()
	if err != nil {
		// The logger is not configured yet, so this one goes straight to stderr.
		os.Stderr.WriteString("ingestion-service failed to start: " + err.Error() + "\n")
		os.Exit(1)
	}

	libs.InitLogger(cfg.Env)
	logger := logging.New(logging.LayerOther).SetContext("service.bootstrap")

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	db, err := libs.InitPostgres(ctx, cfg.DatabaseURL)
	if err != nil {
		logger.Error(logging.Meta{Message: "Failed to connect to the database", Error: err})
		os.Exit(1)
	}
	defer libs.ClosePostgres()

	runtime := config.NewRuntime(cfg, appconfig.NewRepository(db).LoadAll)
	if _, err := runtime.Reload(ctx); err != nil {
		// No app_configs table yet (core-api migration not deployed) must not
		// stop a service that is fully configured from env.
		logger.Warn(logging.Meta{Message: "Admin config not applied, checking env alone", Error: err})
		if err := cfg.Validate(); err != nil {
			logger.Error(logging.Meta{Message: "Invalid configuration — refusing to start", Error: err})
			os.Exit(1)
		}
	}
	for _, problem := range runtime.Status().Problems {
		logger.Warn(logging.Meta{Message: "Admin config problem: " + problem})
	}

	// Run log lines go to pipeline_run_logs from here on, for the admin page.
	runLogs := runlog.NewWriter(db)
	runLogCtx, stopRunLogs := context.WithCancel(context.WithoutCancel(ctx))
	runLogs.Start(runLogCtx)
	logging.SetRunLogSink(runLogs.Sink)

	app := routes.Build(ctx, runtime, db)

	// Nothing can be in flight yet, so any open run row belongs to a process
	// that died. Close them before a scheduler can open a new one.
	if closed, err := app.PipelineRunRepo.CloseOrphaned(ctx); err != nil {
		logger.Warn(logging.Meta{Message: "Could not close orphaned runs", Error: err})
	} else {
		logger.Info(logging.Meta{Message: "Orphaned runs closed", Data: closed})
	}

	// Startup token check: a dead token must fail the boot, not the 3am run.
	// A rate limit or an outage at Instagram must not: refusing to start would
	// take the admin API, filter and processing down with it, and every restart
	// would spend one more call against the same limit.
	tokenCtx, cancelToken := context.WithTimeout(ctx, 30*time.Second)
	err = app.IngestionService.VerifyToken(tokenCtx)
	cancelToken()
	if err != nil && !instagram.IsTokenRejected(err) {
		logger.Warn(logging.Meta{Message: "Could not check the Instagram access token, starting anyway", Error: err})
	} else if err != nil {
		logger.Error(logging.Meta{
			Message: "Instagram access token is not usable — refusing to start. Check IG_ACCESS_TOKEN, IG_USER_ID and IG_API_VERSION.",
			Error:   err,
		})
		os.Exit(1)
	}

	if err := app.IngestionCron.Run(ctx); err != nil {
		logger.Error(logging.Meta{Message: "Failed to start the ingestion scheduler", Error: err})
		os.Exit(1)
	}
	if err := app.FilterCron.Run(ctx); err != nil {
		logger.Error(logging.Meta{Message: "Failed to start the filter scheduler", Error: err})
		os.Exit(1)
	}
	if err := app.ProcessingCron.Run(ctx); err != nil {
		logger.Error(logging.Meta{Message: "Failed to start the processing scheduler", Error: err})
		os.Exit(1)
	}

	go refreshConfig(ctx, app.Reloader, runtime.Source())
	go pruneCallLogs(ctx, app.LLMCallRepo, runtime.Source())

	go func() {
		logger.Info(logging.Meta{Message: "HTTP server listening", Data: map[string]any{"addr": app.Server.Addr}})
		if err := app.Server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error(logging.Meta{Message: "HTTP server stopped unexpectedly", Error: err})
			stop()
		}
	}()

	<-ctx.Done()
	logger.Info(logging.Meta{Message: "Shutdown signal received, draining"})

	shutdownCtx, cancelShutdown := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancelShutdown()

	app.IngestionCron.Stop(shutdownCtx)
	app.FilterCron.Stop(shutdownCtx)
	app.ProcessingCron.Stop(shutdownCtx)
	// A manually triggered run is not owned by the cron scheduler, so wait for
	// each separately — otherwise its run row stays stuck on `running`/`polling`.
	app.IngestionService.WaitIdle(shutdownCtx)
	app.FilterService.WaitIdle(shutdownCtx)
	app.ProcessingService.WaitIdle(shutdownCtx)
	app.PipelineService.WaitIdle(shutdownCtx)
	app.TransitService.WaitIdle(shutdownCtx)
	app.Recalculator.WaitIdle(shutdownCtx)
	app.FoodService.WaitIdle(shutdownCtx)
	if err := app.Server.Shutdown(shutdownCtx); err != nil {
		logger.Error(logging.Meta{Message: "HTTP server shutdown failed", Error: err})
	}

	// Last: the drained runs above still write their closing log lines.
	logging.SetRunLogSink(nil)
	stopRunLogs()
	select {
	case <-runLogs.Done():
	case <-shutdownCtx.Done():
	}

	logger.Info(logging.Meta{Message: "Shutdown complete"})
}

type reloader interface {
	Reload(ctx context.Context) error
}

// refreshConfig re-reads app_configs on an interval. Saving in the admin
// already reloads immediately; this covers a reload call that failed and
// edits made straight in the database. The interval is itself editable; a new
// one is picked up when the current wait ends.
func refreshConfig(ctx context.Context, r reloader, src config.Source) {
	logger := logging.New(logging.LayerOther).SetContext("service.configRefresh", logging.SetContextOptions{Silent: true})
	timer := time.NewTimer(src.Get().Admin.ConfigRefreshInterval)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := r.Reload(ctx); err != nil {
				logger.Warn(logging.Meta{Message: "Config refresh rejected, keeping the current configuration", Error: err})
			}
			timer.Reset(src.Get().Admin.ConfigRefreshInterval)
		}
	}
}

// pruneCallLogs enforces LLM_LOG_RETENTION_DAYS once at boot and then every
// six hours, with whatever retention is configured at that moment.
func pruneCallLogs(ctx context.Context, repo *llmcall.Repository, src config.Source) {
	logger := logging.New(logging.LayerOther).SetContext("service.pruneCallLogs", logging.SetContextOptions{Silent: true})
	prune := func() {
		days := src.Get().Admin.LLMLogRetentionDays
		if days <= 0 {
			return
		}
		deleted, err := repo.DeleteOlderThan(ctx, time.Now().AddDate(0, 0, -days))
		if err != nil {
			logger.Warn(logging.Meta{Message: "Failed to prune llm call logs", Error: err})
			return
		}
		if deleted > 0 {
			logger.Info(logging.Meta{Message: "Pruned llm call logs", Data: map[string]any{"deleted": deleted, "retention_days": days}})
		}
	}

	prune()
	ticker := time.NewTicker(6 * time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			prune()
		}
	}
}
