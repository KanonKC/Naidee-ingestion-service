package routes

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"event/ingestion-service/internal/config"
	filtercontroller "event/ingestion-service/internal/controllers/filter"
	foodcontroller "event/ingestion-service/internal/controllers/food"
	igprofilecontroller "event/ingestion-service/internal/controllers/igprofile"
	ingestioncontroller "event/ingestion-service/internal/controllers/ingestion"
	pipelinecontroller "event/ingestion-service/internal/controllers/pipeline"
	processingcontroller "event/ingestion-service/internal/controllers/processing"
	systemcontroller "event/ingestion-service/internal/controllers/system"
	transitcontroller "event/ingestion-service/internal/controllers/transit"
	walkingcontroller "event/ingestion-service/internal/controllers/walking"
	"event/ingestion-service/internal/cron"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/claude"
	"event/ingestion-service/internal/providers/filterswitch"
	"event/ingestion-service/internal/providers/geocode"
	"event/ingestion-service/internal/providers/googlechat"
	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/providers/overpass"
	"event/ingestion-service/internal/providers/supabasestorage"
	"event/ingestion-service/internal/providers/walking"
	"event/ingestion-service/internal/repositories/event"
	"event/ingestion-service/internal/repositories/filterrun"
	"event/ingestion-service/internal/repositories/foodplace"
	"event/ingestion-service/internal/repositories/foodrun"
	"event/ingestion-service/internal/repositories/igrawpost"
	"event/ingestion-service/internal/repositories/igsource"
	"event/ingestion-service/internal/repositories/ingestionrun"
	"event/ingestion-service/internal/repositories/llmcall"
	"event/ingestion-service/internal/repositories/pipelinerun"
	"event/ingestion-service/internal/repositories/processingrun"
	transitrepository "event/ingestion-service/internal/repositories/transit"
	"event/ingestion-service/internal/repositories/transitrun"
	"event/ingestion-service/internal/repositories/venue"
	"event/ingestion-service/internal/repositories/walkingrun"
	"event/ingestion-service/internal/services/filter"
	"event/ingestion-service/internal/services/food"
	"event/ingestion-service/internal/services/igprofile"
	"event/ingestion-service/internal/services/ingestion"
	"event/ingestion-service/internal/services/pipeline"
	"event/ingestion-service/internal/services/postimage"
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
	PipelineService   *pipeline.Service
	TransitService    *transitservice.Service
	Recalculator      *transitservice.Recalculator
	FoodService       *food.Service
	PipelineRunRepo   *pipelinerun.Repository
	LLMCallRepo       *llmcall.Repository
	Instagram         *instagram.Instagram
	Reloader          *configReloader
}

// Build wires every dependency by hand, mirroring routes.ts in blaze-backend:
// providers, then repositories, then services, then controllers, then routes.
// No DI container — the wiring is meant to be readable top to bottom.
//
// cfg is the live configuration; runtime reloads it when an admin edits a
// value (see config.Runtime).
func Build(ctx context.Context, runtime *config.Runtime, db *pgxpool.Pool) *App {
	cfg := runtime.Source()
	logger := logging.New(logging.LayerOther).SetContext("routes.build", logging.SetContextOptions{Silent: true})

	// Providers
	instagramProvider := instagram.New(cfg)
	googleChatProvider := googlechat.New(cfg)
	claudeProvider := claude.New(cfg)
	filterProvider := filterswitch.New(cfg)
	logger.Info(logging.Meta{Message: "filter provider selected", Data: map[string]any{"provider": cfg.Get().Filter.Provider}})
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
	llmCallRepository := llmcall.NewRepository(db)
	pipelineRunRepository := pipelinerun.NewRepository(db)
	transitRepository := transitrepository.NewRepository(db)
	transitRunRepository := transitrun.NewRepository(db)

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
	transitService := transitservice.NewService(cfg, transitRepository, transitRunRepository, overpassProvider, walkingRouter)
	recalculator := transitservice.NewRecalculator(transitService, walkingrun.NewRepository(db))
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

	filterService.SetCallLog(llmCallRepository)
	processingService.SetCallLog(llmCallRepository)
	imageKeeper := postimage.NewService(cfg, igRawPostRepository, instagramProvider, supabasestorage.New(cfg))
	processingService.SetImageKeeper(imageKeeper)

	foodService := food.NewService(
		cfg,
		igSourceRepository,
		igRawPostRepository,
		foodplace.NewRepository(db),
		foodrun.NewRepository(db),
		llmCallRepository,
		instagramProvider,
		claude.NewFood(cfg),
		geocodeProvider,
		transitService,
		imageKeeper,
	)

	ingestionCron := cron.New(cfg, ingestionService)
	filterCron := cron.NewFilter(cfg, filterService)
	processingCron := cron.NewProcessing(cfg, processingService)
	pipelineService := pipeline.NewService(ingestionService, filterService, processingService, instagramProvider, map[string]pipeline.Scheduler{
		"ingestion":  ingestionCron,
		"filter":     filterCron,
		"processing": processingCron,
	})
	reloader := &configReloader{runtime: runtime, crons: []scheduleSyncer{ingestionCron, filterCron, processingCron}, checkToken: func() {
		go instagramProvider.CheckTokenIfDue(ctx)
	}}

	// Controller Layer
	systemCtrl := systemcontroller.NewController(systemSvc)
	ingestionCtrl := ingestioncontroller.NewController(ctx, cfg, ingestionService)
	filterCtrl := filtercontroller.NewController(ctx, cfg, filterService)
	processingCtrl := processingcontroller.NewController(ctx, cfg, processingService)
	transitCtrl := transitcontroller.NewController(ctx, cfg, transitService)
	walkingCtrl := walkingcontroller.NewController(ctx, cfg, recalculator)
	foodCtrl := foodcontroller.NewController(ctx, cfg, foodService)
	igProfileCtrl := igprofilecontroller.NewController(cfg, igprofile.NewService(instagramProvider, imageKeeper))
	pipelineCtrl := pipelinecontroller.NewController(ctx, cfg, pipelineService, reloader)

	// Routes — this service is write-side only. /health is for container
	// health checks; the admin routes are internal tooling and never public.
	// The read API that serves the website is a separate service entirely.
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", systemCtrl.Health)

	if cfg.Get().Admin.APIKey != "" {
		mux.HandleFunc("POST /api/v1/admin/ingestion/trigger", ingestionCtrl.Trigger)
		mux.HandleFunc("GET /api/v1/admin/ingestion/runs/{id}", ingestionCtrl.GetRun)
		mux.HandleFunc("POST /api/v1/admin/filter/trigger", filterCtrl.TriggerRun)
		mux.HandleFunc("GET /api/v1/admin/filter/runs/{id}", filterCtrl.GetRun)
		mux.HandleFunc("POST /api/v1/admin/processing/trigger", processingCtrl.TriggerRun)
		mux.HandleFunc("GET /api/v1/admin/processing/runs/{id}", processingCtrl.GetRun)
		mux.HandleFunc("POST /api/v1/admin/transit/trigger", transitCtrl.TriggerRefresh)
		mux.HandleFunc("GET /api/v1/admin/transit/runs/{id}", transitCtrl.GetRun)
		mux.HandleFunc("POST /api/v1/admin/walking/trigger", walkingCtrl.Trigger)
		mux.HandleFunc("GET /api/v1/admin/walking/runs/{id}", walkingCtrl.GetRun)
		mux.HandleFunc("POST /api/v1/admin/food/trigger", foodCtrl.TriggerRun)
		mux.HandleFunc("GET /api/v1/admin/food/runs/{id}", foodCtrl.GetRun)
		mux.HandleFunc("POST /api/v1/admin/instagram/profile", igProfileCtrl.Fetch)
		mux.HandleFunc("POST /api/v1/admin/pipeline/run-all", pipelineCtrl.RunAll)
		mux.HandleFunc("GET /api/v1/admin/pipeline/status", pipelineCtrl.Status)
		mux.HandleFunc("GET /api/v1/admin/config/status", pipelineCtrl.ConfigStatus)
		mux.HandleFunc("POST /api/v1/admin/config/reload", pipelineCtrl.ReloadConfig)
		mux.HandleFunc("POST /api/v1/admin/config/secrets/{key}/sealed", pipelineCtrl.SealedSecret)
		logger.Info(logging.Meta{Message: "Admin routes enabled", Data: map[string]any{"routes": []string{
			"POST /api/v1/admin/ingestion/trigger",
			"GET /api/v1/admin/ingestion/runs/{id}",
			"POST /api/v1/admin/filter/trigger",
			"GET /api/v1/admin/filter/runs/{id}",
			"POST /api/v1/admin/processing/trigger",
			"GET /api/v1/admin/processing/runs/{id}",
			"POST /api/v1/admin/transit/trigger",
			"GET /api/v1/admin/transit/runs/{id}",
			"POST /api/v1/admin/walking/trigger",
			"GET /api/v1/admin/walking/runs/{id}",
			"POST /api/v1/admin/food/trigger",
			"GET /api/v1/admin/food/runs/{id}",
			"POST /api/v1/admin/instagram/profile",
			"POST /api/v1/admin/pipeline/run-all",
			"GET /api/v1/admin/pipeline/status",
			"GET /api/v1/admin/config/status",
			"POST /api/v1/admin/config/reload",
			"POST /api/v1/admin/config/secrets/{key}/sealed",
		}}})
	} else {
		// Registering them unauthenticated would be worse than not having them.
		logger.Warn(logging.Meta{Message: "Admin routes disabled: ADMIN_API_KEY is not set"})
	}

	server := &http.Server{
		Addr:              fmt.Sprintf("%s:%d", cfg.Get().BindAddress, cfg.Get().Port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return &App{
		Server:            server,
		IngestionCron:     ingestionCron,
		FilterCron:        filterCron,
		ProcessingCron:    processingCron,
		IngestionService:  ingestionService,
		FilterService:     filterService,
		ProcessingService: processingService,
		PipelineService:   pipelineService,
		TransitService:    transitService,
		Recalculator:      recalculator,
		FoodService:       foodService,
		PipelineRunRepo:   pipelineRunRepository,
		LLMCallRepo:       llmCallRepository,
		Instagram:         instagramProvider,
		Reloader:          reloader,
	}
}
