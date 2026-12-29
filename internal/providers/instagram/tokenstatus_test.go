package instagram

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"event/ingestion-service/internal/config"
)

// graphStub answers /me and Business Discovery separately, and counts calls.
type graphStub struct {
	me, discovery string
	calls         atomic.Int32
}

const (
	meOK        = `{"id":"1"}`
	discoveryOK = `{"business_discovery":{"id":"1","username":"venue","media":{"data":[]}}}`
	expired     = `{"error":{"message":"Session has expired","code":190}}`
	noScope     = `{"error":{"message":"Missing permission","code":200}}`
	rateLimited = `{"error":{"message":"Limit reached","code":4}}`
)

func newTokenClient(t *testing.T, stub *graphStub, token string) (*Instagram, *config.Store) {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		stub.calls.Add(1)
		body := stub.discovery
		if strings.HasSuffix(r.URL.Path, "/me") {
			body = stub.me
		}
		if strings.Contains(body, `"error"`) {
			w.WriteHeader(http.StatusBadRequest)
		}
		w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	store := config.NewStore(withToken(token))
	provider := New(store)
	provider.baseURL = server.URL
	return provider, store
}

func withToken(token string) *config.Configurations {
	return &config.Configurations{Instagram: config.InstagramConfigurations{AccessToken: token, UserID: "1784", APIVersion: "v25.0", MediaLimit: 25}}
}

func expectState(t *testing.T, p *Instagram, state TokenState, reason string) {
	t.Helper()
	if got := p.TokenStatus(); got.State != state || got.Reason != reason {
		t.Fatalf("token status = %+v, want state %q reason %q", got, state, reason)
	}
}

func TestExpiredTokenIsReportedAndClearsWhenReplaced(t *testing.T) {
	ctx := context.Background()
	stub := &graphStub{me: expired}
	provider, store := newTokenClient(t, stub, "old")
	expectState(t, provider, TokenUnknown, "")

	provider.CheckTokenIfDue(ctx)
	expectState(t, provider, TokenUnusable, ReasonRejected)

	// Checked a moment ago: not again yet.
	provider.CheckTokenIfDue(ctx)
	if calls := stub.calls.Load(); calls != 1 {
		t.Fatalf("%d calls, want 1", calls)
	}

	// New credentials are checked at once, without waiting out the interval.
	stub.me = meOK
	store.Set(withToken("new"))
	expectState(t, provider, TokenUnknown, "")
	provider.CheckTokenIfDue(ctx)
	expectState(t, provider, TokenOK, "")
}

func TestUnusableTokenIsRetriedAfterTheInterval(t *testing.T) {
	stub := &graphStub{me: expired}
	provider, _ := newTokenClient(t, stub, "token")
	provider.CheckTokenIfDue(context.Background())

	past := time.Now().Add(-tokenRecheckAfter)
	provider.health.status.CheckedAt = &past
	stub.me = meOK
	provider.CheckTokenIfDue(context.Background())
	expectState(t, provider, TokenOK, "")
}

func TestMissingTokenNeverReachesInstagram(t *testing.T) {
	stub := &graphStub{me: meOK, discovery: discoveryOK}
	provider, _ := newTokenClient(t, stub, "")
	provider.CheckTokenIfDue(context.Background())
	expectState(t, provider, TokenUnusable, ReasonMissing)

	if _, err := provider.DiscoverMedia(context.Background(), "venue", 1); !IsFatal(err) {
		t.Fatalf("err = %v, want a fatal error that stops the run", err)
	}
	if calls := stub.calls.Load(); calls != 0 {
		t.Fatalf("%d calls, want 0", calls)
	}
}

func TestPermissionProblemOnlyClearsOnARealFetch(t *testing.T) {
	ctx := context.Background()
	stub := &graphStub{me: meOK, discovery: noScope}
	provider, _ := newTokenClient(t, stub, "token")

	provider.DiscoverMedia(ctx, "venue", 1)
	expectState(t, provider, TokenUnusable, ReasonPermission)

	provider.VerifyToken(ctx)
	expectState(t, provider, TokenUnusable, ReasonPermission)

	stub.discovery = discoveryOK
	provider.DiscoverMedia(ctx, "venue", 1)
	expectState(t, provider, TokenOK, "")
}

func TestRateLimitSaysNothingAboutTheToken(t *testing.T) {
	ctx := context.Background()
	stub := &graphStub{me: rateLimited, discovery: rateLimited}
	provider, _ := newTokenClient(t, stub, "token")
	provider.VerifyToken(ctx)
	expectState(t, provider, TokenUnknown, "")

	stub.me = meOK
	provider.VerifyToken(ctx)
	provider.DiscoverMedia(ctx, "venue", 1)
	expectState(t, provider, TokenOK, "")
}

func TestLateAnswerForAnOldTokenIsIgnored(t *testing.T) {
	provider, store := newTokenClient(t, &graphStub{}, "old")
	old := store.Get().Instagram
	store.Set(withToken("new"))
	provider.record(old, &APIError{Kind: ErrFatal, Code: 190}, false)
	expectState(t, provider, TokenUnknown, "")
}

func TestStatusNeverShowsTheToken(t *testing.T) {
	stub := &graphStub{me: `{"error":{"message":"Malformed access token s3cret","code":190}}`}
	provider, _ := newTokenClient(t, stub, "s3cret")
	provider.CheckTokenIfDue(context.Background())
	if message := provider.TokenStatus().Message; message != "Malformed access token [token]" {
		t.Fatalf("message = %q", message)
	}
}
