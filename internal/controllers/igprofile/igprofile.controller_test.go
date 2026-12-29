package igprofile

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/providers/instagram"
	igprofileservice "event/ingestion-service/internal/services/igprofile"
)

type fakeInstagram struct {
	err   error
	calls int
}

func (f *fakeInstagram) DiscoverProfile(context.Context, string) (*instagram.Profile, error) {
	f.calls++
	return &instagram.Profile{IGUserID: "17", Username: "bacc", Name: "BACC", PictureURL: "https://cdn/a.jpg"}, f.err
}

type fakeAvatars struct{ err error }

func (f *fakeAvatars) KeepAvatar(context.Context, string, string) (string, error) {
	return "https://ours/a.jpg", f.err
}

func TestFetch(t *testing.T) {
	ig, avatars := &fakeInstagram{}, &fakeAvatars{}
	cfg := &config.Configurations{Admin: config.AdminConfigurations{APIKey: "k"}}
	controller := NewController(config.NewStore(cfg), igprofileservice.NewService(ig, avatars))

	apiErr := func(kind instagram.ErrorKind, code int) error {
		return &instagram.APIError{Kind: kind, Code: code, Message: "m"}
	}
	for name, test := range map[string]struct {
		key, username  string
		igErr, picture error
		status         int
		body           string
		called         int
	}{
		"found":      {"k", "bacc", nil, nil, 200, `{"username":"bacc","name":"BACC","profile_image_url":"https://ours/a.jpg"}`, 1},
		"no picture": {"k", "bacc", nil, errors.New("down"), 200, `"profile_image_url":null`, 1},
		"wrong key":  {"x", "bacc", nil, nil, 401, "", 0},
		"injection":  {"k", "a){id}", nil, nil, 400, "invalid_username", 0},
		"empty":      {"k", "", nil, nil, 400, "invalid_username", 0},
		"not found":  {"k", "bacc", apiErr(instagram.ErrPermanent, 110), nil, 422, "ig_account_not_found", 1},
		"dead token": {"k", "bacc", apiErr(instagram.ErrFatal, 190), nil, 503, "ig_token_rejected", 1},
		"rate limit": {"k", "bacc", apiErr(instagram.ErrFatal, 4), nil, 503, "ig_rate_limited", 1},
		"outage":     {"k", "bacc", apiErr(instagram.ErrTransient, 2), nil, 503, "ig_unavailable", 1},
		"no answer":  {"k", "bacc", context.DeadlineExceeded, nil, 503, "ig_unavailable", 1},
	} {
		t.Run(name, func(t *testing.T) {
			ig.err, ig.calls, avatars.err = test.igErr, 0, test.picture
			r := httptest.NewRequest(http.MethodPost, "/?", nil)
			q := r.URL.Query()
			q.Set("username", test.username)
			r.URL.RawQuery = q.Encode()
			r.Header.Set("x-api-key", test.key)
			w := httptest.NewRecorder()
			controller.Fetch(w, r)
			if w.Code != test.status || !strings.Contains(w.Body.String(), test.body) || ig.calls != test.called {
				t.Errorf("%d %s, %d calls", w.Code, w.Body, ig.calls)
			}
		})
	}
}
