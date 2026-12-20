package logging

import (
	"sync/atomic"
	"time"
)

// RunLogEntry is one log line that belongs to a pipeline run. Lines with both
// a run_id and a step attached (see TLogger.With) are copied here, on top of
// going to stdout, so the admin page can show a run's history without anyone
// grepping container logs.
type RunLogEntry struct {
	Step    string
	RunID   int64
	At      time.Time
	Level   string
	Context string
	Message string
	Data    any
	Error   string
}

// RunLogSink receives run log lines. It must never block: it is called inline
// from the logger, on the hot path of every run.
type RunLogSink func(RunLogEntry)

var runLogSink atomic.Pointer[RunLogSink]

// SetRunLogSink installs the sink. Before it is called, and in tests, run log
// lines only go to stdout.
func SetRunLogSink(sink RunLogSink) {
	if sink == nil {
		runLogSink.Store(nil)
		return
	}
	runLogSink.Store(&sink)
}

func (l *TLogger) toRunLog(level string, meta Meta) {
	if l.runID == 0 || l.step == "" {
		return
	}
	sink := runLogSink.Load()
	if sink == nil {
		return
	}
	entry := RunLogEntry{
		Step:    l.step,
		RunID:   l.runID,
		At:      time.Now(),
		Level:   level,
		Context: l.context,
		Message: meta.Message,
		Data:    meta.Data,
	}
	if meta.Error != nil {
		entry.Error = meta.Error.Error()
	}
	(*sink)(entry)
}
