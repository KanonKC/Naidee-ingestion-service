package config

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func validBase() *Configurations {
	return &Configurations{
		DatabaseURL: "postgres://x",
		Port:        8082,
		Instagram:   InstagramConfigurations{AccessToken: "env-token-1234", UserID: "1784", APIVersion: "v25.0", MediaLimit: 25},
		LLM: LLMConfigurations{
			APIKey: "sk-env", Model: "claude-haiku-4-5", MaxTokens: 500, PostLimit: 5000,
			FilterModel: "claude-haiku-4-5", FilterMaxTokens: 50, FilterPostLimit: 20000,
			PollInterval: 30 * time.Second, PollTimeout: 2 * time.Hour,
		},
		Filter:         FilterConfigurations{Provider: FilterProviderClaude},
		Geocode:        GeocodeConfigurations{BaseURL: "https://nominatim.openstreetmap.org", UserAgent: "naidee", MinInterval: time.Second},
		IngestionCron:  IngestionCronConfigurations{Schedule: "0 */6 * * *", WorkerConcurrency: 3},
		FilterCron:     FilterCronConfigurations{Schedule: "*/20 * * * *"},
		ProcessingCron: ProcessingCronConfigurations{Schedule: "*/30 * * * *"},
		Transit:        TransitConfigurations{OverpassURL: "https://overpass-api.de/api/interpreter", StationRefreshInterval: 720 * time.Hour, MaxWalkMin: 30, StationsPerVenue: 3, VenueBatch: 200},
		Admin:          AdminConfigurations{ConfigRefreshInterval: time.Minute, LLMLogRetentionDays: 180},
	}
}

func testKey(t *testing.T) string {
	t.Helper()
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(key)
}

func ptr(s string) *string { return &s }

func rows(values ...StoredValue) StoredValueLoader {
	return func(context.Context) ([]StoredValue, error) { return values, nil }
}

func TestEncryptDecryptRoundTrip(t *testing.T) {
	key := testKey(t)
	sealed, err := EncryptValue(key, "secret-token")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(sealed, "v1:") {
		t.Fatalf("sealed = %q, want v1: prefix", sealed)
	}
	plain, err := DecryptValue(key, sealed)
	if err != nil || plain != "secret-token" {
		t.Fatalf("DecryptValue = %q, %v", plain, err)
	}
	if _, err := DecryptValue(testKey(t), sealed); err == nil {
		t.Fatal("decrypting with another key succeeded")
	}
}

func TestAdminValueWinsOverEnv(t *testing.T) {
	base := validBase()
	base.Admin.ConfigEncryptionKey = testKey(t)
	sealed, _ := EncryptValue(base.Admin.ConfigEncryptionKey, "admin-token-9876")

	runtime := NewRuntime(base, rows(
		StoredValue{Key: "LLM_MODEL", Value: ptr("claude-sonnet-5-5")},
		StoredValue{Key: "IG_ACCESS_TOKEN", ValueEncrypted: &sealed, IsSecret: true},
	))
	cfg, err := runtime.Reload(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if cfg.LLM.Model != "claude-sonnet-5-5" {
		t.Errorf("LLM_MODEL = %q, want the admin value", cfg.LLM.Model)
	}
	if cfg.Instagram.AccessToken != "admin-token-9876" {
		t.Errorf("IG_ACCESS_TOKEN = %q, want the decrypted admin value", cfg.Instagram.AccessToken)
	}
	if cfg.LLM.MaxTokens != 500 {
		t.Errorf("LLM_MAX_TOKENS = %d, want env value 500", cfg.LLM.MaxTokens)
	}
	if base.LLM.Model != "claude-haiku-4-5" {
		t.Error("Reload mutated the env base")
	}
	if runtime.Source().Get() != cfg {
		t.Error("the store does not serve the reloaded configuration")
	}

	for _, key := range runtime.Status().Keys {
		if key.Key == "IG_ACCESS_TOKEN" {
			if key.Source != "admin" || key.Value != "••••9876" || strings.Contains(key.EnvValue, "env-token") {
				t.Errorf("IG_ACCESS_TOKEN status = %+v, want admin source and masked values", key)
			}
		}
	}
}

func TestRemovedRowFallsBackToEnv(t *testing.T) {
	stored := []StoredValue{{Key: "LLM_MODEL", Value: ptr("claude-sonnet-5-5")}}
	runtime := NewRuntime(validBase(), func(context.Context) ([]StoredValue, error) { return stored, nil })
	if _, err := runtime.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}

	stored = nil
	cfg, err := runtime.Reload(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LLM.Model != "claude-haiku-4-5" {
		t.Errorf("LLM_MODEL = %q, want env value after reset", cfg.LLM.Model)
	}
}

func TestInvalidMergedConfigKeepsThePreviousOne(t *testing.T) {
	stored := []StoredValue{}
	runtime := NewRuntime(validBase(), func(context.Context) ([]StoredValue, error) { return stored, nil })
	before, _ := runtime.Reload(context.Background())

	// Valid on its own, invalid together with the env poll interval.
	stored = []StoredValue{{Key: "BATCH_POLL_TIMEOUT", Value: ptr("10s")}}
	if _, err := runtime.Reload(context.Background()); err == nil {
		t.Fatal("Reload accepted a timeout shorter than the poll interval")
	}
	if runtime.Source().Get() != before {
		t.Error("a rejected reload replaced the configuration in force")
	}
}

func TestBadRowIsSkippedNotFatal(t *testing.T) {
	runtime := NewRuntime(validBase(), rows(
		StoredValue{Key: "LLM_MAX_TOKENS", Value: ptr("lots")},
		StoredValue{Key: "CRON_SCHEDULE", Value: ptr("every day")},
		StoredValue{Key: "DATABASE_URL", Value: ptr("postgres://evil")},
		StoredValue{Key: "IG_ACCESS_TOKEN", ValueEncrypted: ptr("v1:AAAA"), IsSecret: true},
	))
	cfg, err := runtime.Reload(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.LLM.MaxTokens != 500 || cfg.IngestionCron.Schedule != "0 */6 * * *" || cfg.DatabaseURL != "postgres://x" {
		t.Errorf("bad rows leaked into the configuration: %+v", cfg)
	}
	if cfg.Instagram.AccessToken != "env-token-1234" {
		t.Error("an undecryptable secret replaced the env value")
	}
	if got := len(runtime.Status().Problems); got != 4 {
		t.Errorf("problems = %d, want 4: %v", got, runtime.Status().Problems)
	}
}

// The admin page reads problems as a list, so a healthy config must encode as
// [] and never as null.
func TestStatusEncodesNoProblemsAsEmptyList(t *testing.T) {
	runtime := NewRuntime(validBase(), rows())
	if _, err := runtime.Reload(context.Background()); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(runtime.Status())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"problems":[]`) {
		t.Errorf("status = %s, want problems to be []", body)
	}
}

func TestMask(t *testing.T) {
	cases := map[string]string{"": "", "short": "••••", "sk-ant-api03-abcd1234": "••••1234"}
	for in, want := range cases {
		if got := Mask(in); got != want {
			t.Errorf("Mask(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEveryKeyRoundTrips(t *testing.T) {
	base := validBase()
	base.Filter.JEV = JEVConfigurations{APIKey: "ts-key", BaseURL: "https://api.typesafe.ai", Model: "jev-1.16.0", Threshold: 0.5, Concurrency: 8, RequestTimeout: 30 * time.Second, MaxRetries: 4}
	base.Alert.GoogleChatWebhookURL = "https://chat.googleapis.com/x"
	base.Transit.OSRMBaseURL = "http://osrm:5000"
	base.Storage = StorageConfigurations{SupabaseURL: "https://ref.supabase.co", SupabaseSecretKey: "sb_secret_x"}

	seen := map[string]bool{}
	for _, key := range Keys {
		if seen[key.Name] {
			t.Errorf("%s is listed twice", key.Name)
		}
		seen[key.Name] = true

		// What the page shows must be a value the page can save back, into the
		// same field.
		next := *base
		if err := key.Apply(&next, key.Value(base)); err != nil {
			t.Errorf("%s: %q does not apply: %v", key.Name, key.Value(base), err)
		}
		if next != *base {
			t.Errorf("%s: applying its own value changed the configuration", key.Name)
		}
	}
	for _, name := range []string{"DATABASE_URL", "PORT", "HTTP_BIND_ADDRESS", "ENV", "ADMIN_API_KEY", "CONFIG_ENCRYPTION_KEY"} {
		if seen[name] {
			t.Errorf("%s must stay env only", name)
		}
	}
}

func TestNewKeysApply(t *testing.T) {
	base := validBase()
	base.Transit.OSRMBaseURL = "http://osrm:5000"
	runtime := NewRuntime(base, rows(
		StoredValue{Key: "OSRM_BASE_URL", Value: ptr("")},
		StoredValue{Key: "TRANSIT_STATION_REFRESH_INTERVAL", Value: ptr("168h")},
		StoredValue{Key: "RUN_ON_STARTUP", Value: ptr("true")},
		StoredValue{Key: "LLM_LOG_RETENTION_DAYS", Value: ptr("0")},
		StoredValue{Key: "NEAR_TRANSIT_WALK_MIN", Value: ptr("12")}, // core-api's own
		StoredValue{Key: "VENUE_ICON_SIZE_PX", Value: ptr("48")},    // core-api's own
		StoredValue{Key: "DAY_TRIP_ENABLED", Value: ptr("false")},   // core-api's own
		StoredValue{Key: "IG_PROFILE_BATCH_SIZE", Value: ptr("5")},  // core-api's own
		StoredValue{Key: "META_APP_SECRET", IsSecret: true, ValueEncrypted: ptr("v1:sealed")},
	))
	cfg, err := runtime.Reload(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Transit.OSRMBaseURL != "" || cfg.Transit.StationRefreshInterval != 168*time.Hour || !cfg.IngestionCron.RunOnStartup || cfg.Admin.LLMLogRetentionDays != 0 {
		t.Errorf("overrides not applied: %+v", cfg)
	}
	if problems := runtime.Status().Problems; len(problems) != 0 {
		t.Errorf("problems = %v, want none", problems)
	}
}

func TestSwitchingToJEVWithoutItsKeyIsRejected(t *testing.T) {
	runtime := NewRuntime(validBase(), rows(StoredValue{Key: "FILTER_PROVIDER", Value: ptr("jev")}))
	if _, err := runtime.Reload(context.Background()); err == nil || !strings.Contains(err.Error(), "TYPESAFE_API_KEY") {
		t.Fatalf("err = %v, want TYPESAFE_API_KEY to be required", err)
	}
}

func TestSealedEnvValue(t *testing.T) {
	base := validBase()
	runtime := NewRuntime(base, rows())
	if _, _, err := runtime.SealedEnvValue("IG_ACCESS_TOKEN"); err == nil {
		t.Error("sealed a secret without CONFIG_ENCRYPTION_KEY")
	}

	base.Admin.ConfigEncryptionKey = testKey(t)
	sealed, ok, err := runtime.SealedEnvValue("IG_ACCESS_TOKEN")
	if err != nil || !ok || strings.Contains(sealed, "env-token") {
		t.Fatalf("SealedEnvValue = %q, %v, %v", sealed, ok, err)
	}
	if plain, err := DecryptValue(base.Admin.ConfigEncryptionKey, sealed); err != nil || plain != "env-token-1234" {
		t.Errorf("decrypted = %q, %v", plain, err)
	}

	if _, ok, err := runtime.SealedEnvValue("TYPESAFE_API_KEY"); ok || err != nil {
		t.Errorf("unset secret = %v, %v; want not set and no error", ok, err)
	}
	for _, name := range []string{"LLM_MODEL", "ADMIN_API_KEY", "CONFIG_ENCRYPTION_KEY", "DATABASE_URL"} {
		if _, _, err := runtime.SealedEnvValue(name); err != ErrNotSecret {
			t.Errorf("%s: err = %v, want ErrNotSecret", name, err)
		}
	}
}

func TestFormatDuration(t *testing.T) {
	cases := map[time.Duration]string{720 * time.Hour: "720h", 90 * time.Minute: "1h30m", time.Minute: "1m", 30 * time.Second: "30s", 10 * time.Minute: "10m", 90 * time.Second: "1m30s"}
	for in, want := range cases {
		if got := formatDuration(in); got != want {
			t.Errorf("formatDuration(%d) = %q, want %q", in, got, want)
		}
	}
}
