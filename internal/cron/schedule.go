package cron

import (
	"fmt"
	"time"

	robfigcron "github.com/robfig/cron/v3"
)

// syncSchedule re-registers a job under a new spec. The new entry is added
// before the old one is removed, so a bad spec leaves the old schedule
// running. All three calls are safe on a running scheduler.
func syncSchedule(scheduler *robfigcron.Cron, id *robfigcron.EntryID, current *string, want string) (bool, error) {
	if scheduler == nil || want == *current {
		return false, nil
	}

	entry := scheduler.Entry(*id)
	if !entry.Valid() {
		return false, fmt.Errorf("no registered job to reschedule")
	}

	newID, err := scheduler.AddJob(want, entry.Job)
	if err != nil {
		return false, fmt.Errorf("reschedule to %q: %w", want, err)
	}
	scheduler.Remove(*id)
	*id = newID
	*current = want
	return true, nil
}

func nextRun(scheduler *robfigcron.Cron, id robfigcron.EntryID) *time.Time {
	if scheduler == nil {
		return nil
	}
	entry := scheduler.Entry(id)
	if !entry.Valid() || entry.Next.IsZero() {
		return nil
	}
	next := entry.Next
	return &next
}
