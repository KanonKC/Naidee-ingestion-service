package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"event/ingestion-service/internal/constants"

	"github.com/joho/godotenv"
)

// MaxBatchRequests is the Message Batches API limit on requests per batch.
const MaxBatchRequests = 100_000

// Load reads configuration from the environment (and a .env file when present)
// and validates it. Every caller is expected to fail fast on a non-nil error —
// a half-configured cron job that dies at 3am is worse than one that never boots.
func Load() (*Configurations, error) {
	cfg, err := parse()
	if err != nil {
		return nil, err
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// LoadEnv reads the environment and checks only what is needed to reach the
// database. Everything else may still come from app_configs: call Validate on
// the merged result (Runtime.Reload does) before booting the jobs.
func LoadEnv() (*Configurations, error) {
	cfg, err := parse()
	if err != nil {
		return nil, err
	}
	if err := cfg.validateBootstrap(); err != nil {
		return nil, err
	}
	return cfg, nil
}

func (c *Configurations) validateBootstrap() error {
	var problems []string
	if c.DatabaseURL == "" {
		problems = append(problems, "DATABASE_URL is required")
	}
	if c.Port < 1 || c.Port > 65535 {
		problems = append(problems, fmt.Sprintf("PORT must be between 1 and 65535, got %d", c.Port))
	}
	if c.Admin.APIKey != "" && len(c.Admin.APIKey) < 32 {
		problems = append(problems, "ADMIN_API_KEY must be at least 32 characters (leave it empty to disable the manual trigger)")
	}
	if c.Admin.ConfigRefreshInterval < 5*time.Second {
		problems = append(problems, "CONFIG_REFRESH_INTERVAL must be >= 5s")
	}
	if c.Admin.LLMLogRetentionDays < 0 {
		problems = append(problems, "LLM_LOG_RETENTION_DAYS must be >= 0 (0 keeps everything)")
	}
	if c.Admin.ConfigEncryptionKey != "" {
		if _, err := decodeKey(c.Admin.ConfigEncryptionKey); err != nil {
			problems = append(problems, "CONFIG_ENCRYPTION_KEY "+err.Error())
		}
	}
	return problemsToError(problems)
}

// Validate is the full boot check, run on the merged env + admin config.
func (c *Configurations) Validate() error { return c.validate() }

// parse reads every field from the environment.
func parse() (*Configurations, error) {
	// Missing .env is fine: in dev/prod the environment is injected by the runtime.
	_ = godotenv.Load()

	cfg := &Configurations{
		Env:         constants.MakeEnvironment(os.Getenv("ENV")),
		Port:        envInt("PORT", 8082),
		DatabaseURL: os.Getenv("DATABASE_URL"),
		BindAddress: envString("HTTP_BIND_ADDRESS", "0.0.0.0"),

		Instagram: InstagramConfigurations{
			AccessToken: os.Getenv("IG_ACCESS_TOKEN"),
			UserID:      os.Getenv("IG_USER_ID"),
			APIVersion:  os.Getenv("IG_API_VERSION"),
			MediaLimit:  envInt("IG_MEDIA_LIMIT", 25),
		},
		LLM: LLMConfigurations{
			APIKey:          os.Getenv("ANTHROPIC_API_KEY"),
			Model:           envString("LLM_MODEL", "claude-haiku-4-5"),
			MaxTokens:       int64(envInt("LLM_MAX_TOKENS", 500)),
			PostLimit:       envInt("LLM_POST_LIMIT", 5000),
			FilterModel:     envString("FILTER_LLM_MODEL", "claude-haiku-4-5"),
			FilterMaxTokens: int64(envInt("FILTER_LLM_MAX_TOKENS", 50)),
			FilterPostLimit: envInt("FILTER_POST_LIMIT", 20000),
			PollInterval:    envDuration("BATCH_POLL_INTERVAL", 30*time.Second),
			PollTimeout:     envDuration("BATCH_POLL_TIMEOUT", 2*time.Hour),
		},
		Filter: FilterConfigurations{
			Provider: strings.ToLower(strings.TrimSpace(envString("FILTER_PROVIDER", FilterProviderClaude))),
			JEV: JEVConfigurations{
				APIKey:         os.Getenv("TYPESAFE_API_KEY"),
				BaseURL:        envString("TYPESAFE_BASE_URL", "https://api.typesafe.ai"),
				Model:          envString("FILTER_JEV_MODEL", "jev-1.16.0"),
				Threshold:      envFloat("FILTER_JEV_THRESHOLD", 0.5),
				Concurrency:    envInt("FILTER_JEV_CONCURRENCY", 8),
				RequestTimeout: envDuration("FILTER_JEV_REQUEST_TIMEOUT", 30*time.Second),
				MaxRetries:     envInt("FILTER_JEV_MAX_RETRIES", 4),
			},
		},
		Geocode: GeocodeConfigurations{
			BaseURL:     envString("GEOCODE_BASE_URL", "https://nominatim.openstreetmap.org"),
			UserAgent:   os.Getenv("GEOCODE_USER_AGENT"),
			MinInterval: envDuration("GEOCODE_MIN_INTERVAL", time.Second),

			VenueDefaultRadiusM: envInt("VENUE_DEFAULT_RADIUS_M", 10),
		},
		Transit: TransitConfigurations{
			OverpassURL:            envString("TRANSIT_OVERPASS_URL", "https://overpass-api.de/api/interpreter"),
			StationRefreshInterval: envDuration("TRANSIT_STATION_REFRESH_INTERVAL", 30*24*time.Hour),
			OSRMBaseURL:            os.Getenv("OSRM_BASE_URL"),
			MaxWalkMin:             envInt("TRANSIT_MAX_WALK_MIN", 30),
			StationsPerVenue:       envInt("TRANSIT_STATIONS_PER_VENUE", 3),
			VenueBatch:             envInt("TRANSIT_VENUE_BATCH", 500),
		},
		Storage: StorageConfigurations{
			SupabaseURL:       os.Getenv("SUPABASE_URL"),
			SupabaseSecretKey: os.Getenv("SUPABASE_SECRET_KEY"),
		},

		IngestionCron: IngestionCronConfigurations{
			Schedule:          envString("CRON_SCHEDULE", "0 */6 * * *"),
			WorkerConcurrency: envInt("WORKER_CONCURRENCY", 3),
			RunOnStartup:      envBool("RUN_ON_STARTUP", false),
		},
		FilterCron: FilterCronConfigurations{
			Schedule:     envString("FILTER_CRON_SCHEDULE", "*/20 * * * *"),
			RunOnStartup: envBool("FILTER_RUN_ON_STARTUP", false),
		},
		ProcessingCron: ProcessingCronConfigurations{
			Schedule:     envString("PROCESSING_CRON_SCHEDULE", "*/30 * * * *"),
			RunOnStartup: envBool("PROCESSING_RUN_ON_STARTUP", false),
		},

		Alert: AlertConfigurations{
			GoogleChatWebhookURL: os.Getenv("GOOGLE_CHAT_WEBHOOK_URL"),
		},
		Admin: AdminConfigurations{
			APIKey:                os.Getenv("ADMIN_API_KEY"),
			ConfigEncryptionKey:   os.Getenv("CONFIG_ENCRYPTION_KEY"),
			ConfigRefreshInterval: envDuration("CONFIG_REFRESH_INTERVAL", time.Minute),
			LLMLogRetentionDays:   envInt("LLM_LOG_RETENTION_DAYS", 180),
		},
	}

	return cfg, nil
}

// validate collects every problem at once so a misconfigured deploy is fixed
// in one pass instead of one restart per missing variable. This one process
// does both ingestion and processing, so it needs both sets of variables to
// boot — there's no "which half is running" split anymore.
func (c *Configurations) validate() error {
	var problems []string

	if c.DatabaseURL == "" {
		problems = append(problems, "DATABASE_URL is required")
	}
	if c.Port < 1 || c.Port > 65535 {
		problems = append(problems, fmt.Sprintf("PORT must be between 1 and 65535, got %d", c.Port))
	}
	if c.Admin.APIKey != "" && len(c.Admin.APIKey) < 32 {
		problems = append(problems, "ADMIN_API_KEY must be at least 32 characters (leave it empty to disable the manual trigger)")
	}

	// Editable from the admin page, so checked on every reload and not just by
	// validateBootstrap.
	if c.Admin.ConfigRefreshInterval < 5*time.Second {
		problems = append(problems, "CONFIG_REFRESH_INTERVAL must be >= 5s")
	}
	if c.Admin.LLMLogRetentionDays < 0 {
		problems = append(problems, "LLM_LOG_RETENTION_DAYS must be >= 0 (0 keeps everything)")
	}

	// IG_ACCESS_TOKEN is not required: without a usable token only ingestion is
	// out of action, and the admin page says so (instagram.TokenStatus).
	if c.Instagram.UserID == "" {
		problems = append(problems, "IG_USER_ID is required")
	}
	if c.Instagram.APIVersion == "" {
		problems = append(problems, "IG_API_VERSION is required (pin it, e.g. v25.0)")
	} else if !strings.HasPrefix(c.Instagram.APIVersion, "v") {
		problems = append(problems, fmt.Sprintf("IG_API_VERSION must look like v25.0, got %q", c.Instagram.APIVersion))
	}
	if c.Instagram.MediaLimit < 1 {
		problems = append(problems, "IG_MEDIA_LIMIT must be >= 1")
	}
	if c.IngestionCron.Schedule == "" {
		problems = append(problems, "CRON_SCHEDULE is required")
	}
	if c.IngestionCron.WorkerConcurrency < 1 {
		problems = append(problems, "WORKER_CONCURRENCY must be >= 1")
	}

	if c.LLM.APIKey == "" {
		problems = append(problems, "ANTHROPIC_API_KEY is required")
	}
	if c.LLM.Model == "" {
		problems = append(problems, "LLM_MODEL is required")
	}
	if c.LLM.MaxTokens < 1 {
		problems = append(problems, "LLM_MAX_TOKENS must be >= 1")
	}
	if c.LLM.PostLimit < 1 {
		problems = append(problems, "LLM_POST_LIMIT must be >= 1")
	}
	// The Batch API caps a batch at 100,000 requests. Refuse a limit that would
	// build a batch the API is guaranteed to reject.
	if c.LLM.PostLimit > MaxBatchRequests {
		problems = append(problems, fmt.Sprintf("LLM_POST_LIMIT must be <= %d (Batch API cap)", MaxBatchRequests))
	}
	if c.LLM.FilterModel == "" {
		problems = append(problems, "FILTER_LLM_MODEL is required")
	}
	if c.LLM.FilterMaxTokens < 1 {
		problems = append(problems, "FILTER_LLM_MAX_TOKENS must be >= 1")
	}
	if c.LLM.FilterPostLimit < 1 {
		problems = append(problems, "FILTER_POST_LIMIT must be >= 1")
	}
	if c.LLM.FilterPostLimit > MaxBatchRequests {
		problems = append(problems, fmt.Sprintf("FILTER_POST_LIMIT must be <= %d (Batch API cap)", MaxBatchRequests))
	}
	switch c.Filter.Provider {
	case FilterProviderClaude:
	case FilterProviderJEV:
		if c.Filter.JEV.APIKey == "" {
			problems = append(problems, "TYPESAFE_API_KEY is required when FILTER_PROVIDER=jev")
		}
		if c.Filter.JEV.BaseURL == "" {
			problems = append(problems, "TYPESAFE_BASE_URL is required when FILTER_PROVIDER=jev")
		}
		if c.Filter.JEV.Model == "" {
			problems = append(problems, "FILTER_JEV_MODEL is required when FILTER_PROVIDER=jev")
		}
		if c.Filter.JEV.Threshold <= 0 || c.Filter.JEV.Threshold >= 1 {
			problems = append(problems, "FILTER_JEV_THRESHOLD must be between 0 and 1 (exclusive)")
		}
		if c.Filter.JEV.Concurrency < 1 {
			problems = append(problems, "FILTER_JEV_CONCURRENCY must be >= 1")
		}
		if c.Filter.JEV.RequestTimeout < time.Second {
			problems = append(problems, "FILTER_JEV_REQUEST_TIMEOUT must be >= 1s")
		}
		if c.Filter.JEV.MaxRetries < 0 {
			problems = append(problems, "FILTER_JEV_MAX_RETRIES must be >= 0")
		}
	default:
		problems = append(problems, fmt.Sprintf("FILTER_PROVIDER must be %q or %q, got %q", FilterProviderClaude, FilterProviderJEV, c.Filter.Provider))
	}
	if c.LLM.PollInterval < time.Second {
		problems = append(problems, "BATCH_POLL_INTERVAL must be >= 1s")
	}
	if c.LLM.PollTimeout <= c.LLM.PollInterval {
		problems = append(problems, "BATCH_POLL_TIMEOUT must be greater than BATCH_POLL_INTERVAL")
	}
	if c.Geocode.BaseURL == "" {
		problems = append(problems, "GEOCODE_BASE_URL is required")
	}
	// Nominatim's usage policy requires an identifiable UA and blocks clients
	// without one, so an empty value is a boot failure rather than a warning.
	if c.Geocode.UserAgent == "" {
		problems = append(problems, "GEOCODE_USER_AGENT is required (Nominatim blocks unidentified clients)")
	}
	if c.Geocode.MinInterval < time.Second && strings.Contains(c.Geocode.BaseURL, "nominatim.openstreetmap.org") {
		problems = append(problems, "GEOCODE_MIN_INTERVAL must be >= 1s against the public Nominatim instance")
	}
	if c.Geocode.VenueDefaultRadiusM < 0 || c.Geocode.VenueDefaultRadiusM > 500 {
		problems = append(problems, "VENUE_DEFAULT_RADIUS_M must be between 0 and 500")
	}
	if c.Transit.OverpassURL == "" {
		problems = append(problems, "TRANSIT_OVERPASS_URL is required")
	}
	if c.Transit.StationRefreshInterval < time.Hour {
		problems = append(problems, "TRANSIT_STATION_REFRESH_INTERVAL must be at least 1h (Overpass is a shared public service)")
	}
	if c.Transit.MaxWalkMin < 1 {
		problems = append(problems, "TRANSIT_MAX_WALK_MIN must be positive")
	}
	if c.Transit.StationsPerVenue < 1 {
		problems = append(problems, "TRANSIT_STATIONS_PER_VENUE must be positive")
	}
	if c.Transit.VenueBatch < 1 {
		problems = append(problems, "TRANSIT_VENUE_BATCH must be positive")
	}
	if c.Storage.SupabaseURL != "" && !strings.HasPrefix(c.Storage.SupabaseURL, "http://") && !strings.HasPrefix(c.Storage.SupabaseURL, "https://") {
		problems = append(problems, "SUPABASE_URL must start with https:// (or be empty to keep Instagram's own image links)")
	}
	if c.FilterCron.Schedule == "" {
		problems = append(problems, "FILTER_CRON_SCHEDULE is required")
	}
	if c.ProcessingCron.Schedule == "" {
		problems = append(problems, "PROCESSING_CRON_SCHEDULE is required")
	}

	return problemsToError(problems)
}

func problemsToError(problems []string) error {
	if len(problems) > 0 {
		return fmt.Errorf("invalid configuration:\n  - %s", strings.Join(problems, "\n  - "))
	}
	return nil
}

func envString(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func envInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return parsed
}

func envBool(key string, fallback bool) bool {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(v)
	if err != nil {
		return fallback
	}
	return parsed
}

func envDuration(key string, fallback time.Duration) time.Duration {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := time.ParseDuration(v)
	if err != nil {
		return fallback
	}
	return parsed
}

func envFloat(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return parsed
}
