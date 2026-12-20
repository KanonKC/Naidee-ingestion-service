package logging

import (
	"errors"
	"testing"
)

func TestOnlyRunLinesReachTheSink(t *testing.T) {
	var got []RunLogEntry
	SetRunLogSink(func(entry RunLogEntry) { got = append(got, entry) })
	defer SetRunLogSink(nil)

	base := New(LayerService).SetContext("service.test", SetContextOptions{Silent: true})
	base.Info(Meta{Message: "not a run line"})
	base.With("run_id", int64(7)).Info(Meta{Message: "no step yet"})

	run := base.With("run_id", int64(7)).With("step", "filter")
	run.Info(Meta{Message: "batch submitted", Data: map[string]any{"requests": 3}})
	run.Error(Meta{Message: "boom", Error: errors.New("bad")})
	run.Debug(Meta{Message: "debug lines stay in stdout"})

	if len(got) != 2 {
		t.Fatalf("sink got %d lines, want 2: %+v", len(got), got)
	}
	if got[0].RunID != 7 || got[0].Step != "filter" || got[0].Level != "info" || got[0].Context != "service.test" {
		t.Errorf("first line = %+v", got[0])
	}
	if got[1].Level != "error" || got[1].Error != "bad" {
		t.Errorf("second line = %+v", got[1])
	}
}
