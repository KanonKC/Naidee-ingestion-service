// Package pipeline runs the three jobs back to back for the admin "Run all"
// button, and reports what the schedulers and jobs are doing right now.
package pipeline

import (
	"context"
	"sync/atomic"
	"time"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/services/filter"
	"event/ingestion-service/internal/services/ingestion"
	"event/ingestion-service/internal/services/processing"
)

// Scheduler is the part of each cron job the status endpoint needs.
type Scheduler interface {
	Next() *time.Time
}

// TokenReporter says whether Instagram can be used right now.
type TokenReporter interface {
	TokenStatus() instagram.TokenStatus
}

type Service struct {
	ingestionService  *ingestion.Service
	filterService     *filter.Service
	processingService *processing.Service
	token             TokenReporter
	schedulers        map[string]Scheduler
	logger            *logging.TLogger

	runningAll atomic.Bool
	inFlight   atomic.Int32
}

func NewService(
	ingestionService *ingestion.Service,
	filterService *filter.Service,
	processingService *processing.Service,
	token TokenReporter,
	schedulers map[string]Scheduler,
) *Service {
	return &Service{
		ingestionService:  ingestionService,
		filterService:     filterService,
		processingService: processingService,
		token:             token,
		schedulers:        schedulers,
		logger:            logging.New(logging.LayerService),
	}
}

// RunAll starts ingest, then filter, then process, each waiting for the one
// before it, in the background. It reports false when a Run all is already
// going. A step that finds its own job busy (a cron run in flight) is skipped
// and the chain moves on: the busy run does the same work anyway.
//
// ctx must outlive the request.
func (s *Service) RunAll(ctx context.Context) bool {
	if !s.runningAll.CompareAndSwap(false, true) {
		return false
	}
	s.inFlight.Add(1)

	go func() {
		defer func() {
			s.inFlight.Add(-1)
			s.runningAll.Store(false)
		}()
		logger := s.logger.SetContext("service.pipeline.runAll")

		if summary, err := s.ingestionService.Run(ctx); err != nil {
			logger.Error(logging.Meta{Message: "Run all: ingestion failed, continuing with what is already in ig_raw_posts", Error: err})
		} else if summary == nil {
			logger.Warn(logging.Meta{Message: "Run all: ingestion already running, skipped"})
		}
		if ctx.Err() != nil {
			return
		}

		if summary, err := s.filterService.Run(ctx); err != nil {
			logger.Error(logging.Meta{Message: "Run all: filter failed", Error: err})
		} else if summary == nil {
			logger.Warn(logging.Meta{Message: "Run all: filter already running, skipped"})
		}
		if ctx.Err() != nil {
			return
		}

		if summary, err := s.processingService.Run(ctx); err != nil {
			logger.Error(logging.Meta{Message: "Run all: processing failed", Error: err})
		} else if summary == nil {
			logger.Warn(logging.Meta{Message: "Run all: processing already running, skipped"})
		}
		logger.Info(logging.Meta{Message: "Run all finished"})
	}()
	return true
}

// WaitIdle blocks until a Run all in flight finishes, or ctx expires.
func (s *Service) WaitIdle(ctx context.Context) {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for s.inFlight.Load() > 0 {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

type StepStatus struct {
	NextRun *time.Time `json:"next_run"`
}

type Status struct {
	RunAllInProgress bool                  `json:"run_all_in_progress"`
	Steps            map[string]StepStatus `json:"steps"`
	// InstagramToken: the service being up does not mean ingestion can work.
	InstagramToken instagram.TokenStatus `json:"instagram_token"`
}

func (s *Service) Status() Status {
	steps := make(map[string]StepStatus, len(s.schedulers))
	for step, scheduler := range s.schedulers {
		steps[step] = StepStatus{NextRun: scheduler.Next()}
	}
	return Status{RunAllInProgress: s.runningAll.Load(), Steps: steps, InstagramToken: s.token.TokenStatus()}
}
