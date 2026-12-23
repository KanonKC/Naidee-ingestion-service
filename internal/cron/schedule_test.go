package cron

import (
	"testing"

	robfigcron "github.com/robfig/cron/v3"
)

func TestSyncScheduleMovesTheJob(t *testing.T) {
	scheduler := robfigcron.New()
	id, err := scheduler.AddFunc("0 */6 * * *", func() {})
	if err != nil {
		t.Fatal(err)
	}
	scheduler.Start()
	defer scheduler.Stop()

	spec := "0 */6 * * *"
	changed, err := syncSchedule(scheduler, &id, &spec, "*/5 * * * *")
	if err != nil || !changed {
		t.Fatalf("syncSchedule = %v, %v; want changed", changed, err)
	}
	if spec != "*/5 * * * *" || len(scheduler.Entries()) != 1 {
		t.Errorf("spec = %q, entries = %d; want the new spec and exactly one job", spec, len(scheduler.Entries()))
	}

	if changed, _ := syncSchedule(scheduler, &id, &spec, "*/5 * * * *"); changed {
		t.Error("an unchanged spec was rescheduled")
	}

	if _, err := syncSchedule(scheduler, &id, &spec, "nonsense"); err == nil {
		t.Error("an invalid spec was accepted")
	}
	if spec != "*/5 * * * *" || len(scheduler.Entries()) != 1 {
		t.Error("a failed reschedule lost the old job")
	}
}
