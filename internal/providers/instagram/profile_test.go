package instagram

import (
	"context"
	"errors"
	"net/http"
	"testing"
)

func TestDiscoverProfile(t *testing.T) {
	var fields string
	answer := `{"business_discovery":{"id":"17","username":"bacc_bangkok","name":"หอศิลป์ BACC","profile_picture_url":"https://cdn/x.jpg?oe=1"},"id":"9"}`
	provider := newTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		fields = r.URL.Query().Get("fields")
		w.Write([]byte(answer))
	})

	profile, err := provider.DiscoverProfile(context.Background(), "bacc_bangkok")
	if err != nil {
		t.Fatal(err)
	}
	if want := (Profile{"17", "bacc_bangkok", "หอศิลป์ BACC", "https://cdn/x.jpg?oe=1"}); *profile != want {
		t.Errorf("got %+v", *profile)
	}
	if want := "business_discovery.username(bacc_bangkok){id,username,name,profile_picture_url}"; fields != want {
		t.Errorf("fields = %q", fields)
	}

	for _, missing := range []string{
		`{"id":"9"}`,
		`{"error":{"message":"Invalid user id","code":110,"error_subcode":2207013}}`,
	} {
		answer = missing
		_, err := provider.DiscoverProfile(context.Background(), "nobody")
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.Kind != ErrPermanent {
			t.Errorf("%s: got %v, want a permanent error", missing, err)
		}
	}
}
