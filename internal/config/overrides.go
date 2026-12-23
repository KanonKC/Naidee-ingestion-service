package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	robfigcron "github.com/robfig/cron/v3"
)

// Key is one setting an admin may override from the dashboard. Anything not
// listed here (DATABASE_URL, PORT, ADMIN_API_KEY, CONFIG_ENCRYPTION_KEY,
// *_RUN_ON_STARTUP) is env only: it is needed before the database is
// reachable, guards the admin itself, or only matters at boot.
//
// core-api keeps the same list (src/config/config-keys.ts) to validate edits.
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
	{Name: "BATCH_POLL_INTERVAL", Group: "batch",
		get: func(c *Configurations) string { return c.LLM.PollInterval.String() },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.LLM.PollInterval = d })},
	{Name: "BATCH_POLL_TIMEOUT", Group: "batch",
		get: func(c *Configurations) string { return c.LLM.PollTimeout.String() },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.LLM.PollTimeout = d })},

	{Name: "GEOCODE_BASE_URL", Group: "geocode",
		get: func(c *Configurations) string { return c.Geocode.BaseURL },
		set: func(c *Configurations, v string) error { c.Geocode.BaseURL = v; return nil }},
	{Name: "GEOCODE_USER_AGENT", Group: "geocode",
		get: func(c *Configurations) string { return c.Geocode.UserAgent },
		set: func(c *Configurations, v string) error { c.Geocode.UserAgent = v; return nil }},
	{Name: "GEOCODE_MIN_INTERVAL", Group: "geocode",
		get: func(c *Configurations) string { return c.Geocode.MinInterval.String() },
		set: durationSetter(func(c *Configurations, d time.Duration) { c.Geocode.MinInterval = d })},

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

	{Name: "GOOGLE_CHAT_WEBHOOK_URL", Group: "alert", Secret: true,
		get: func(c *Configurations) string { return c.Alert.GoogleChatWebhookURL },
		set: func(c *Configurations, v string) error { c.Alert.GoogleChatWebhookURL = v; return nil }},
}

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
