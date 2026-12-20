// Package runmeta carries who started a run through the context, so the
// repositories that open run rows can record it without every service and
// constructor growing a parameter for it.
package runmeta

import "context"

const (
	// TriggerCron is a scheduled run. It is the default: no metadata on the
	// context means the scheduler started it.
	TriggerCron = "cron"
	// TriggerManual is a run started from the admin trigger endpoints.
	TriggerManual = "manual"
)

type Meta struct {
	Trigger string
	// TriggeredBy is the admin who pressed Run, as forwarded by core-api in
	// x-admin-actor. Nil for cron runs and for callers that did not say.
	TriggeredBy *string
}

type ctxKey struct{}

// WithManual marks ctx as a manual run started by actor ("" when unknown).
func WithManual(ctx context.Context, actor string) context.Context {
	meta := Meta{Trigger: TriggerManual}
	if actor != "" {
		meta.TriggeredBy = &actor
	}
	return context.WithValue(ctx, ctxKey{}, meta)
}

// From returns the run metadata on ctx, defaulting to a cron run.
func From(ctx context.Context) Meta {
	if meta, ok := ctx.Value(ctxKey{}).(Meta); ok {
		return meta
	}
	return Meta{Trigger: TriggerCron}
}
