package config

import (
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
	"time"

	robfigcron "github.com/robfig/cron/v3"
)

// Key is one setting an admin may override from the dashboard. Anything not
// listed here (DATABASE_URL, PORT, HTTP_BIND_ADDRESS, ENV, ADMIN_API_KEY,
// CONFIG_ENCRYPTION_KEY) is env only: it is needed before the database is
// reachable, or it guards the admin itself.
//
// Every key is read live except *_RUN_ON_STARTUP, which only matters at the
// next boot.
//
// core-api keeps the same list (src/admin/config-keys.ts) to validate edits and
// to describe each key.
type Key struct {
	Name   string
	Group  string
	Secret bool
	get    func(*Configurations) string
	set    func(*Configurations, string) error
}

// Keys is the editable catalog, in dashboard order.
var Keys = []Key{
	{Name: "IG_ACCESS_TOKEN", Group: "instagram", Secret: true,
		get: func(c *Configurations) string { return c.Instagram.AccessToken },
		set: func(c *Configurations, v string) error { c.Instagram.AccessToken = v; return nil }},
	{Name: "IG_USER_ID", Group: "instagram",
		get: func(c *Configurations) string { return c.Instagram.UserID },
		set: func(c *Configurations, v string) error { c.Instagram.UserID = v; return nil }},
	{Name: "IG_API_VERSION", Group: "instagram",
		get: func(c *Configurations) string { return c.Instagram.APIVersion },
		set: func(c *Configurations, v string) error { c.Instagram.APIVersion = v; return nil }},
	{Name: "IG_MEDIA_LIMIT", Group: "instagram",
		get: func(c *Configurations) string { return strconv.Itoa(c.Instagram.MediaLimit) },
		set: intSetter(func(c *Configurations, n int) { c.Instagram.MediaLimit = n })},

	{Name: "ANTHROPIC_API_KEY", Group: "llm", Secret: true,
		get: func(c *Configurations) string { return c.LLM.APIKey },
		set: func(c *Configurations, v string) error { c.LLM.APIKey = v; return nil }},
	{Name: "LLM_MODEL", Group: "llm",
		get: func(c *Configurations) string { return c.LLM.Model },
		set: func(c *Configurations, v string) error { c.LLM.Model = v; return nil }},
	{Name: "LLM_MAX_TOKENS", Group: "llm",
		get: func(c *Configurations) string { return strconv.FormatInt(c.LLM.MaxTokens, 10) },
		set: intSetter(func(c *Configurations, n int) { c.LLM.MaxTokens = int64(n) })},
	{Name: "LLM_POST_LIMIT", Group: "llm",
		get: func(c *Configurations) string { return strconv.Itoa(c.LLM.PostLimit) },
		set: intSetter(func(c *Configurations, n int) { c.LLM.PostLimit = n })},
	{Name: "FILTER_LLM_MODEL", Group: "filter",
		get: func(c *Configurations) string { return c.LLM.FilterModel },
		set: func(c *Configurations, v string) error { c.LLM.FilterModel = v; return nil }},
	{Name: "FILTER_LLM_MAX_TOKENS", Group: "filter",
		get: func(c *Configurations) string { return strconv.FormatInt(c.LLM.FilterMaxTokens, 10) },
		set: intSetter(func(c *Configurations, n int) { c.LLM.FilterMaxTokens = int64(n) })},
	{Name: "FILTER_POST_LIMIT", Group: "filter",
		get: func(c *Configurations) string { return strconv.Itoa(c.LLM.FilterPostLimit) },
		set: intSetter(func(c *Configurations, n int) { c.LLM.FilterPostLimit = n })},
	{Name: "FILTER_PROVIDER", Group: "filter",
		get: func(c *Configurations) string { return c.Filter.Provider },
		set: func(c *Configurations, v string) error { c.Filter.Provider = strings.ToLower(v); return nil }},
	{Name: "TYPESAFE_API_KEY", Group: "filter", Secret: true,
		get: func(c *Configurations) string { return c.Filter.JEV.APIKey },
		set: func(c *Configurations, v string) error { c.Filter.JEV.APIKey = v; return nil }},
	{Name: "TYPESAFE_BASE_URL", Group: "filter",
		get: func(c *Configurations) string { return c.Filter.JEV.BaseURL },
		set: func(c *Configurations, v string) error { c.Filter.JEV.BaseURL = v; return nil }},
	{Name: "FILTER_JEV_MODEL", Group: "filter",
		get: func(c *Configurations) string { return c.Filter.JEV.Model },
		set: func(c *Configurations, v string) error { c.Filter.JEV.Model = v; return nil }},
	{Name: "FILTER_JEV_THRESHOLD", Group: "filter",
		get: func(c *Configurations) string { return strconv.FormatFloat(c.Filter.JEV.Threshold, 'f', -1, 64) },
		set: floatSetter(func(c *Configurations, f float64) { c.Filter.JEV.Threshold = f })},
	{Name: "FILTER_JEV_CONCURRENCY", Group: "filter",
		get: func(c *Configurations) string { return strconv.Itoa(c.Filter.JEV.Concurrency) },
		set: intSetter(func(c *Configurations, n int) { c.Filter.JEV.Concurrency = n })},
	{Name: "FILTER_JEV_REQUEST_TIMEOUT", Group: "filter",
		get: func(c *Configurations) string { return formatDuration(c.Filter.JEV.RequestTimeout) },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.Filter.JEV.RequestTimeout = d })},
	{Name: "FILTER_JEV_MAX_RETRIES", Group: "filter",
		get: func(c *Configurations) string { return strconv.Itoa(c.Filter.JEV.MaxRetries) },
		set: intSetter(func(c *Configurations, n int) { c.Filter.JEV.MaxRetries = n })},
	{Name: "BATCH_POLL_INTERVAL", Group: "batch",
		get: func(c *Configurations) string { return formatDuration(c.LLM.PollInterval) },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.LLM.PollInterval = d })},
	{Name: "BATCH_POLL_TIMEOUT", Group: "batch",
		get: func(c *Configurations) string { return formatDuration(c.LLM.PollTimeout) },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.LLM.PollTimeout = d })},

	{Name: "GEOCODE_BASE_URL", Group: "geocode",
		get: func(c *Configurations) string { return c.Geocode.BaseURL },
		set: func(c *Configurations, v string) error { c.Geocode.BaseURL = v; return nil }},
	{Name: "GEOCODE_USER_AGENT", Group: "geocode",
		get: func(c *Configurations) string { return c.Geocode.UserAgent },
		set: func(c *Configurations, v string) error { c.Geocode.UserAgent = v; return nil }},
	{Name: "GEOCODE_MIN_INTERVAL", Group: "geocode",
		get: func(c *Configurations) string { return formatDuration(c.Geocode.MinInterval) },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.Geocode.MinInterval = d })},
	{Name: "VENUE_DEFAULT_RADIUS_M", Group: "geocode",
		get: func(c *Configurations) string { return strconv.Itoa(c.Geocode.VenueDefaultRadiusM) },
		set: intSetter(func(c *Configurations, n int) { c.Geocode.VenueDefaultRadiusM = n })},

	{Name: "TRANSIT_OVERPASS_URL", Group: "transit",
		get: func(c *Configurations) string { return c.Transit.OverpassURL },
		set: func(c *Configurations, v string) error { c.Transit.OverpassURL = v; return nil }},
	{Name: "TRANSIT_STATION_REFRESH_INTERVAL", Group: "transit",
		get: func(c *Configurations) string { return formatDuration(c.Transit.StationRefreshInterval) },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.Transit.StationRefreshInterval = d })},
	// An empty admin value is meaningful here: it turns OSRM off and goes back
	// to the straight-line estimate even when the env var is set.
	{Name: "OSRM_BASE_URL", Group: "transit",
		get: func(c *Configurations) string { return c.Transit.OSRMBaseURL },
		set: func(c *Configurations, v string) error { c.Transit.OSRMBaseURL = v; return nil }},
	{Name: "TRANSIT_MAX_WALK_MIN", Group: "transit",
		get: func(c *Configurations) string { return strconv.Itoa(c.Transit.MaxWalkMin) },
		set: intSetter(func(c *Configurations, n int) { c.Transit.MaxWalkMin = n })},
	{Name: "TRANSIT_STATIONS_PER_VENUE", Group: "transit",
		get: func(c *Configurations) string { return strconv.Itoa(c.Transit.StationsPerVenue) },
		set: intSetter(func(c *Configurations, n int) { c.Transit.StationsPerVenue = n })},
	{Name: "TRANSIT_VENUE_BATCH", Group: "transit",
		get: func(c *Configurations) string { return strconv.Itoa(c.Transit.VenueBatch) },
		set: intSetter(func(c *Configurations, n int) { c.Transit.VenueBatch = n })},

	{Name: "SUPABASE_URL", Group: "storage",
		get: func(c *Configurations) string { return c.Storage.SupabaseURL },
		set: func(c *Configurations, v string) error { c.Storage.SupabaseURL = v; return nil }},
	{Name: "SUPABASE_SECRET_KEY", Group: "storage", Secret: true,
		get: func(c *Configurations) string { return c.Storage.SupabaseSecretKey },
		set: func(c *Configurations, v string) error { c.Storage.SupabaseSecretKey = v; return nil }},

	{Name: "CRON_SCHEDULE", Group: "schedule",
		get: func(c *Configurations) string { return c.IngestionCron.Schedule },
		set: cronSetter(func(c *Configurations, v string) { c.IngestionCron.Schedule = v })},
	{Name: "FILTER_CRON_SCHEDULE", Group: "schedule",
		get: func(c *Configurations) string { return c.FilterCron.Schedule },
		set: cronSetter(func(c *Configurations, v string) { c.FilterCron.Schedule = v })},
	{Name: "PROCESSING_CRON_SCHEDULE", Group: "schedule",
		get: func(c *Configurations) string { return c.ProcessingCron.Schedule },
		set: cronSetter(func(c *Configurations, v string) { c.ProcessingCron.Schedule = v })},
	{Name: "WORKER_CONCURRENCY", Group: "schedule",
		get: func(c *Configurations) string { return strconv.Itoa(c.IngestionCron.WorkerConcurrency) },
		set: intSetter(func(c *Configurations, n int) { c.IngestionCron.WorkerConcurrency = n })},
	{Name: "RUN_ON_STARTUP", Group: "schedule",
		get: func(c *Configurations) string { return strconv.FormatBool(c.IngestionCron.RunOnStartup) },
		set: boolSetter(func(c *Configurations, b bool) { c.IngestionCron.RunOnStartup = b })},
	{Name: "FILTER_RUN_ON_STARTUP", Group: "schedule",
		get: func(c *Configurations) string { return strconv.FormatBool(c.FilterCron.RunOnStartup) },
		set: boolSetter(func(c *Configurations, b bool) { c.FilterCron.RunOnStartup = b })},
	{Name: "PROCESSING_RUN_ON_STARTUP", Group: "schedule",
		get: func(c *Configurations) string { return strconv.FormatBool(c.ProcessingCron.RunOnStartup) },
		set: boolSetter(func(c *Configurations, b bool) { c.ProcessingCron.RunOnStartup = b })},

	{Name: "GOOGLE_CHAT_WEBHOOK_URL", Group: "alert", Secret: true,
		get: func(c *Configurations) string { return c.Alert.GoogleChatWebhookURL },
		set: func(c *Configurations, v string) error { c.Alert.GoogleChatWebhookURL = v; return nil }},

	{Name: "LLM_LOG_RETENTION_DAYS", Group: "system",
		get: func(c *Configurations) string { return strconv.Itoa(c.Admin.LLMLogRetentionDays) },
		set: intSetter(func(c *Configurations, n int) { c.Admin.LLMLogRetentionDays = n })},
	{Name: "CONFIG_REFRESH_INTERVAL", Group: "system",
		get: func(c *Configurations) string { return formatDuration(c.Admin.ConfigRefreshInterval) },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.Admin.ConfigRefreshInterval = d })},
}

// foreignKeys are app_configs rows core-api reads for itself. They are not
// ours to apply, and not a problem to report either.
var foreignKeys = map[string]bool{"NEAR_TRANSIT_WALK_MIN": true, "VENUE_ICON_SIZE_PX": true, "DAY_TRIP_ENABLED": true, "IG_PROFILE_BATCH_SIZE": true, "META_APP_ID": true, "META_APP_SECRET": true}

// LookupKey finds a catalog entry by name.
func LookupKey(name string) (Key, bool) {
	for _, key := range Keys {
		if key.Name == name {
			return key, true
		}
	}
	return Key{}, false
}

// Value is the key's value in c, formatted the way an admin would type it.
func (k Key) Value(c *Configurations) string { return k.get(c) }

// Apply parses raw and writes it into c.
func (k Key) Apply(c *Configurations, raw string) error { return k.set(c, strings.TrimSpace(raw)) }

// EnvSet reports whether the key has a non-empty value in the environment.
func (k Key) EnvSet() bool { return os.Getenv(k.Name) != "" }

// Mask shows the last 4 characters of a secret, and nothing for short ones.
func Mask(value string) string {
	if value == "" {
		return ""
	}
	if len(value) <= 8 {
		return "••••"
	}
	return "••••" + value[len(value)-4:]
}

func intSetter(assign func(*Configurations, int)) func(*Configurations, string) error {
	return func(c *Configurations, v string) error {
		n, err := strconv.Atoi(v)
		if err != nil {
			return fmt.Errorf("must be an integer")
		}
		assign(c, n)
		return nil
	}
}

func floatSetter(assign func(*Configurations, float64)) func(*Configurations, string) error {
	return func(c *Configurations, v string) error {
		f, err := strconv.ParseFloat(v, 64)
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return fmt.Errorf("must be a number")
		}
		assign(c, f)
		return nil
	}
}

func boolSetter(assign func(*Configurations, bool)) func(*Configurations, string) error {
	return func(c *Configurations, v string) error {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return fmt.Errorf("must be true or false")
		}
		assign(c, b)
		return nil
	}
}

// formatDuration is Duration.String without the zero tail: 720h, not 720h0m0s.
func formatDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = strings.TrimSuffix(s, "0s")
	}
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return s
}

func durationSetter(assign func(*Configurations, time.Duration)) func(*Configurations, string) error {
	return func(c *Configurations, v string) error {
		d, err := time.ParseDuration(v)
		if err != nil {
			return fmt.Errorf("must be a duration like 30s or 2h")
		}
		assign(c, d)
		return nil
	}
}

var cronParser = robfigcron.NewParser(robfigcron.Minute | robfigcron.Hour | robfigcron.Dom | robfigcron.Month | robfigcron.Dow | robfigcron.Descriptor)

func cronSetter(assign func(*Configurations, string)) func(*Configurations, string) error {
	return func(c *Configurations, v string) error {
		if _, err := cronParser.Parse(v); err != nil {
			return fmt.Errorf("must be a 5-field cron expression: %w", err)
		}
		assign(c, v)
		return nil
	}
}
