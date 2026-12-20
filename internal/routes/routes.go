package routes

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"event/ingestion-service/internal/config"
	filtercontroller "event/ingestion-service/internal/controllers/filter"
	ingestioncontroller "event/ingestion-service/internal/controllers/ingestion"
	processingcontroller "event/ingestion-service/internal/controllers/processing"
	systemcontroller "event/ingestion-service/internal/controllers/system"
	"event/ingestion-service/internal/cron"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/providers/geocode"
	"event/ingestion-service/internal/providers/googlechat"
	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/providers/overpass"
	"event/ingestion-service/internal/providers/typesafe"
	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/event"
	"event/ingestion-service/internal/repositories/filterrun"
	"event/ingestion-service/internal/repositories/igrawpost"
	"event/ingestion-service/internal/repositories/igsource"
	"event/ingestion-service/internal/repositories/ingestionrun"
	"event/ingestion-service/internal/repositories/processingrun"
	transitrepository "event/ingestion-service/internal/repositories/transit"
	"event/ingestion-service/internal/repositories/venue"
	"event/ingestion-service/internal/services/filter"
	"event/ingestion-service/internal/services/ingestion"
	"event/ingestion-service/internal/services/processing"
	systemservice "event/ingestion-service/internal/services/system"
	transitservice "event/ingestion-service/internal/services/transit"

	"github.com/jackc/pgx/v5/pgxpool"
)

// App holds everything main needs to start and stop the service — one HTTP
// server and three independent cron schedules (ingestion, filter, processing)
// sharing one process.
type App struct {
	Server            *http.Server
	IngestionCron     *cron.IngestionCron
	FilterCron        *cron.FilterCron
	ProcessingCron    *cron.ProcessingCron
	IngestionService  *ingestion.Service
	FilterService     *filter.Service
	ProcessingService *processing.Service
}

// Build wires every dependency by hand, mirroring routes.ts in blaze-backend:
// providers, then repositories, then services, then controllers, then routes.
// No DI container — the wiring is meant to be readable top to bottom.
func Build(ctx context.Context, cfg *config.Configurations, db *pgxpool.Pool) *App {
	logger := logging.New(logging.LayerOther).SetContext("routes.build", logging.SetContextOptions{Silent: true})

	// Providers
	instagramProvider := instagram.New(cfg)
	googleChatProvider := googlechat.New(cfg)
	claudeProvider := claude.New(cfg)
	filterProvider := newFilterProvider(cfg)
	logger.Info(logging.Meta{Message: "filter provider selected", Data: map[string]any{"provider": cfg.Filter.Provider}})
	geocodeProvider := geocode.New(cfg)
	overpassProvider := overpass.New(cfg)
	walkingRouter := walking.New(cfg)

	// Repository Layer
	igSourceRepository := igsource.NewRepository(db)
	igRawPostRepository := igrawpost.NewRepository(db)
	ingestionRunRepository := ingestionrun.NewRepository(db)
	eventRepository := event.NewRepository(db)
	venueRepository := venue.NewRepository(db)
	processingRunRepository := processingrun.NewRepository(db)
	filterRunRepository := filterrun.NewRepository(db)
	transitRepository := transitrepository.NewRepository(db)

	// Service Layer
	systemSvc := systemservice.NewService(db)
	ingestionService := ingestion.NewService(
		cfg,
		igSourceRepository,
		igRawPostRepository,
		ingestionRunRepository,
		instagramProvider,
		googleChatProvider,
	)
	filterService := filter.NewService(
		cfg,
		igRawPostRepository,
		filterRunRepository,
		filterProvider,
	)
	transitService := transitservice.NewService(cfg, transitRepository, overpassProvider, walkingRouter)
	processingService := processing.NewService(
		cfg,
		igRawPostRepository,
		eventRepository,
		venueRepository,
		processingRunRepository,
		claudeProvider,
		geocodeProvider,
		transitService,
	)

	// Controller Layer
	systemCtrl := systemcontroller.NewController(systemSvc)
	ingestionCtrl := ingestioncontroller.NewController(ctx, cfg, ingestionService)
	filterCtrl := filtercontroller.NewController(ctx, cfg, filterService)
	processingCtrl := processingcontroller.NewController(ctx, cfg, processingService)

	// Routes — this service is write-side only. /health is for container
	// health checks; the admin routes are internal tooling and never public.
	// The read API that serves the website is a separate service entirely.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", systemCtrl.Health)

	if cfg.Admin.APIKey != "" {
		mux.HandleFunc("POST /api/v1/admin/ingestion/trigger", ingestionCtrl.Trigger)
		mux.HandleFunc("GET /api/v1/admin/ingestion/runs/{id}", ingestionCtrl.GetRun)
		mux.HandleFunc("POST /api/v1/admin/filter/trigger", filterCtrl.TriggerRun)
		mux.HandleFunc("GET /api/v1/admin/filter/runs/{id}", filterCtrl.GetRun)
		mux.HandleFunc("POST /api/v1/admin/processing/trigger", processingCtrl.TriggerRun)
		mux.HandleFunc("GET /api/v1/admin/processing/runs/{id}", processingCtrl.GetRun)
		logger.Info(logging.Meta{Message: "Admin routes enabled", Data: map[string]any{"routes": []string{
			"POST /api/v1/admin/ingestion/trigger",
			"GET /api/v1/admin/ingestion/runs/{id}",
			"POST /api/v1/admin/filter/trigger",
			"GET /api/v1/admin/filter/runs/{id}",
			"POST /api/v1/admin/processing/trigger",
			"GET /api/v1/admin/processing/runs/{id}",
		}}})
	} else {
		// Registering them unauthenticated would be worse than not having them.
		logger.Warn(logging.Meta{Message: "Admin routes disabled: ADMIN_API_KEY is not set"})
	}

	server := &http.Server{
		Addr:              fmt.Sprintf("%s:%d", cfg.BindAddress, cfg.Port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return &App{
		Server:            server,
		IngestionCron:     cron.New(cfg, ingestionService),
		FilterCron:        cron.NewFilter(cfg, filterService),
		ProcessingCron:    cron.NewProcessing(cfg, processingService),
		IngestionService:  ingestionService,
		FilterService:     filterService,
		ProcessingService: processingService,
	}
}

// newFilterProvider picks the is_event backend from FILTER_PROVIDER. Config
// validation has already rejected any other value.
func newFilterProvider(cfg *config.Configurations) claude.FilterClient {
	if cfg.Filter.Provider == config.FilterProviderJEV {
		return typesafe.NewFilter(cfg)
	}
	return claude.NewFilter(cfg)
}
