package config

import (
	"time"

	"event/ingestion-service/internal/constants"
)

// Configurations is the typed shape of every setting this service reads from
// the environment. It mirrors the Configurations interface in blaze-backend.
type Configurations struct {
	Env         constants.Environment
	Port        int
	BindAddress string
	DatabaseURL string

	Instagram InstagramConfigurations
	LLM       LLMConfigurations
	Filter    FilterConfigurations
	Geocode   GeocodeConfigurations
	Transit   TransitConfigurations
	Storage   StorageConfigurations

	IngestionCron  IngestionCronConfigurations
	FilterCron     FilterCronConfigurations
	ProcessingCron ProcessingCronConfigurations

	Alert AlertConfigurations
	Admin AdminConfigurations
}

type InstagramConfigurations struct {
	// AccessToken is a long-lived token (60 days). See README on rotation.
	AccessToken string
	// UserID is our own IG Business account, the node Business Discovery runs against.
	UserID string
	// APIVersion is pinned on purpose — never rely on the Graph API default.
	APIVersion string
	// MediaLimit is how many recent posts to pull per source.
	MediaLimit int
}

type LLMConfigurations struct {
	APIKey string
	// Model is the Claude model every batch request runs against.
	Model string
	// MaxTokens caps each extraction so a runaway response cannot inflate the bill.
	MaxTokens int64
	// PostLimit bounds how many raw posts one run submits. Guards against a
	// first-day backlog too large for a single batch.
	PostLimit int
	// FilterModel is the Claude model the is_event gate runs against. Separate
	// from Model because the gate answers one boolean and the extraction pass
	// fills a whole schema — there is no reason they must be the same model.
	FilterModel string
	// FilterMaxTokens caps each gate answer. `{"is_event": true}` is a handful of
	// tokens, so this is deliberately tiny.
	FilterMaxTokens int64
	// FilterPostLimit bounds how many unfiltered posts one filter run submits.
	// Larger than PostLimit on purpose: the gate is the cheap pass, and it is the
	// one that has to chew through the whole backlog.
	FilterPostLimit int
	// PollInterval is how often a submitted batch is checked for completion.
	// Shared by both batches — a batch is a batch.
	PollInterval time.Duration
	// PollTimeout gives up on a batch that never ends. The batch keeps running on
	// Anthropic's side; the posts stay unprocessed and the next run retries them.
	PollTimeout time.Duration
}

// Filter providers. Claude is the default so an unset FILTER_PROVIDER keeps the
// behaviour this service shipped with; JEV is opt-in.
const (
	FilterProviderClaude = "claude"
	FilterProviderJEV    = "jev"
)

// FilterConfigurations picks which model judges is_event, and holds the
// settings only the JEV backend needs. The Claude backend keeps reading
// LLM.FilterModel / LLM.FilterMaxTokens, so switching back is one setting.
type FilterConfigurations struct {
	// Provider is FilterProviderClaude or FilterProviderJEV.
	Provider string
	// JEV holds the TypeSafe settings. Only validated when Provider is jev.
	JEV JEVConfigurations
}

type JEVConfigurations struct {
	APIKey string
	// BaseURL is the TypeSafe API root. Overridable for the US-only endpoint
	// (api.us.typesafe.ai, billed at 1.1x) and for tests.
	BaseURL string
	// Model is pinned to a version, not jev-latest: the alias moves, and a moved
	// classifier silently changes which posts are let through.
	Model string
	// Threshold is the noul probability at or above which a post counts as an
	// event. Kept low on purpose: a false positive only costs one extraction
	// call (processing re-checks is_event), a false negative loses the event.
	Threshold float64
	// Concurrency is how many requests are in flight at once. The API has no
	// batch endpoint, so this is what bounds a run's wall time.
	Concurrency int
	// RequestTimeout caps one HTTP call, retries not included.
	RequestTimeout time.Duration
	// MaxRetries is how many times a 429/529/5xx or network failure is retried
	// before that one post is left unjudged for the next run.
	MaxRetries int
}

type GeocodeConfigurations struct {
	BaseURL string
	// UserAgent is mandatory: Nominatim blocks unidentified clients.
	UserAgent string
	// MinInterval is the client-side rate limit. The public instance allows one
	// request per second and blocks IPs that go faster.
	MinInterval time.Duration
	// VenueDefaultRadiusM is how close, in metres, a new location must be to an
	// existing venue to count as that venue, for venues without a radius_m of
	// their own. Keep it small: different places can be 15 m apart.
	VenueDefaultRadiusM int
}

// TransitConfigurations drives the BTS/MRT station tagging that runs at the end
// of every processing run: station list from OpenStreetMap (Overpass), walking
// times from OSRM when configured, and how many stations to keep per venue.
type TransitConfigurations struct {
	// OverpassURL is the Overpass API interpreter endpoint the station list is
	// pulled from. The User-Agent is GEOCODE_USER_AGENT: same OSM etiquette.
	OverpassURL string
	// StationRefreshInterval is how old the station list may get before the
	// next processing run pulls it again. Monthly by default: new lines open
	// a few times a year, and Overpass is a shared public service.
	StationRefreshInterval time.Duration
	// OSRMBaseURL is a self-hosted OSRM with the foot profile, e.g.
	// http://osrm:5000. Optional: empty means walking time is estimated as
	// straight-line distance x 1.3 at 80 m per minute.
	OSRMBaseURL string
	// MaxWalkMin is the furthest a station may be and still be stored in
	// venue_transit. Wider than the 10-minute "near" filter on purpose, so the
	// Day Trip planner can still use the walk to a station 20 minutes away.
	MaxWalkMin int
	// StationsPerVenue is how many of the closest stations are kept per venue.
	StationsPerVenue int
	// VenueBatch caps how many venues one processing run tags, so the first
	// backfill cannot hold a run open for long.
	VenueBatch int
}

// StorageConfigurations is where post images are copied to, because the links
// Instagram returns stop working after a few days. Optional: when either value
// is empty no image is copied and the site falls back to Instagram's links.
type StorageConfigurations struct {
	// SupabaseURL is the project URL, https://<ref>.supabase.co.
	SupabaseURL string
	// SupabaseSecretKey is an sb_secret_... key (or the legacy service_role
	// JWT). It bypasses row level security, so it never leaves this service.
	SupabaseSecretKey string
}

// Enabled reports whether images can be copied at all.
func (s StorageConfigurations) Enabled() bool {
	return s.SupabaseURL != "" && s.SupabaseSecretKey != ""
}

// IngestionCronConfigurations drives the ingestion job's schedule — pulling
// posts from Instagram. Unprefixed env vars, since it was this module's first
// cron job.
type IngestionCronConfigurations struct {
	Schedule          string
	WorkerConcurrency int
	RunOnStartup      bool
}

// ProcessingCronConfigurations drives the processing job's schedule —
// extracting events from raw posts. A separate, faster-ticking schedule from
// IngestionCron's, so its env vars are PROCESSING_-prefixed to avoid colliding.
type ProcessingCronConfigurations struct {
	Schedule     string
	RunOnStartup bool
}

// FilterCronConfigurations drives the filter job's schedule — deciding is_event
// for freshly ingested posts. It ticks faster than processing because it is the
// gate everything else queues behind, and its batches are cheap. FILTER_-prefixed
// for the same reason PROCESSING_ is.
type FilterCronConfigurations struct {
	Schedule     string
	RunOnStartup bool
}

type AlertConfigurations struct {
	// GoogleChatWebhookURL is optional. When empty, alerting is a no-op.
	GoogleChatWebhookURL string
}

type AdminConfigurations struct {
	// ConfigEncryptionKey decrypts secret values stored in app_configs
	// (AES-256-GCM, 32 bytes, base64). Env only: it cannot live in the table it
	// unlocks. Empty means secret overrides are ignored.
	ConfigEncryptionKey string
	// ConfigRefreshInterval is how often app_configs is re-read. Saving in the
	// admin also triggers an immediate reload, so this is only a backstop.
	ConfigRefreshInterval time.Duration
	// LLMLogRetentionDays prunes llm_call_logs older than this. 0 keeps all.
	LLMLogRetentionDays int

	// APIKey guards every admin route (ingestion's and processing's alike),
	// checked via the same x-api-key header and AuthenticateAdmin middleware.
	// When empty, none of the admin routes are registered at all — an
	// unauthenticated trigger is worse than no trigger.
	APIKey string
}
