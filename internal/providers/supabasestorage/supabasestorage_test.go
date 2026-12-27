package supabasestorage

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"event/ingestion-service/internal/config"
)

func newStorage(t *testing.T, key string, handler http.HandlerFunc) (*Storage, string) {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	cfg := &config.Configurations{Storage: config.StorageConfigurations{SupabaseURL: server.URL + "/", SupabaseSecretKey: key}}
	return New(config.NewStore(cfg)), server.URL
}

func TestUploadCreatesTheMissingBucketOnce(t *testing.T) {
	var calls []string
	bucket := false
	storage, base := newStorage(t, "sb_secret_abc", func(w http.ResponseWriter, r *http.Request) {
		calls = append(calls, r.URL.Path)
		if r.Header.Get("apikey") != "sb_secret_abc" || r.Header.Get("Authorization") != "" {
			t.Errorf("a secret key belongs in the apikey header only, got %v", r.Header)
		}
		if r.URL.Path == "/storage/v1/bucket" {
			bucket = true
			return
		}
		if !bucket {
			w.WriteHeader(http.StatusBadRequest)
			io.WriteString(w, `{"statusCode":"404","error":"Bucket not found","message":"Bucket not found"}`)
			return
		}
		if body, _ := io.ReadAll(r.Body); string(body) != "img" || r.Header.Get("Content-Type") != "image/jpeg" {
			t.Errorf("unexpected upload %q %q", body, r.Header.Get("Content-Type"))
		}
	})

	got, err := storage.Upload(context.Background(), "posts/1.jpg", "image/jpeg", []byte("img"))
	if err != nil {
		t.Fatal(err)
	}
	if want := base + "/storage/v1/object/public/post-images/posts/1.jpg"; got != want {
		t.Errorf("url = %q, want %q", got, want)
	}
	if len(calls) != 3 {
		t.Errorf("calls = %v, want upload, bucket, upload", calls)
	}
}

func TestLegacyKeyIsAlsoSentAsBearer(t *testing.T) {
	storage, _ := newStorage(t, "eyJlegacy", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer eyJlegacy" {
			t.Errorf("Authorization = %q", r.Header.Get("Authorization"))
		}
	})
	if _, err := storage.Upload(context.Background(), "a.jpg", "image/jpeg", nil); err != nil {
		t.Fatal(err)
	}
}

func TestUploadReportsARejectedKey(t *testing.T) {
	storage, _ := newStorage(t, "sb_secret_bad", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusUnauthorized)
	})
	if _, err := storage.Upload(context.Background(), "a.jpg", "image/jpeg", nil); err == nil {
		t.Fatal("expected an error")
	}
}

func TestDelete(t *testing.T) {
	storage, _ := newStorage(t, "sb_secret_x", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete || r.URL.Path != "/storage/v1/object/post-images/posts/1.jpg" {
			t.Errorf("%s %s", r.Method, r.URL.Path)
		}
	})
	if err := storage.Delete(context.Background(), "posts/1.jpg"); err != nil {
		t.Fatal(err)
	}
}
