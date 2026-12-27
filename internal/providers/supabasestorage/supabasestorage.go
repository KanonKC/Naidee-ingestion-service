// Package supabasestorage uploads files to a public Supabase Storage bucket.
package supabasestorage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"event/ingestion-service/internal/config"
)

const (
	// Bucket holds the post images. Public, because the website shows them to
	// everyone; writing still needs the secret key.
	Bucket         = "post-images"
	requestTimeout = 60 * time.Second
	// cacheSeconds is long because the file at a path never changes.
	cacheSeconds = "31536000"
)

type Storage struct {
	src    config.Source
	client *http.Client
}

func New(cfg config.Source) *Storage {
	return &Storage{src: cfg, client: &http.Client{Timeout: requestTimeout}}
}

// Upload stores data at path, replacing what is there, and returns its public
// URL. The bucket is created the first time it turns out to be missing.
func (s *Storage) Upload(ctx context.Context, path, contentType string, data []byte) (string, error) {
	err := s.put(ctx, path, contentType, data)
	if isMissingBucket(err) {
		if err := s.createBucket(ctx); err != nil {
			return "", err
		}
		err = s.put(ctx, path, contentType, data)
	}
	if err != nil {
		return "", err
	}
	return s.base() + "/object/public/" + Bucket + "/" + path, nil
}

func (s *Storage) put(ctx context.Context, path, contentType string, data []byte) error {
	return s.post(ctx, "/object/"+Bucket+"/"+path, map[string]string{
		"Content-Type":  contentType,
		"Cache-Control": "max-age=" + cacheSeconds,
		"x-upsert":      "true",
	}, data)
}

// Delete removes the file at path.
func (s *Storage) Delete(ctx context.Context, path string) error {
	return s.send(ctx, http.MethodDelete, "/object/"+Bucket+"/"+path, nil, nil)
}

func (s *Storage) createBucket(ctx context.Context) error {
	body, err := json.Marshal(map[string]any{"id": Bucket, "name": Bucket, "public": true})
	if err != nil {
		return err
	}
	err = s.post(ctx, "/bucket", map[string]string{"Content-Type": "application/json"}, body)
	// Another upload may have created it a moment ago.
	if apiErr, ok := err.(*apiError); ok && strings.Contains(strings.ToLower(apiErr.body), "already exists") {
		return nil
	}
	return err
}

func (s *Storage) post(ctx context.Context, path string, headers map[string]string, body []byte) error {
	return s.send(ctx, http.MethodPost, path, headers, body)
}

func (s *Storage) send(ctx context.Context, method, path string, headers map[string]string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, method, s.base()+path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build storage request: %w", err)
	}
	key := s.src.Get().Storage.SupabaseSecretKey
	req.Header.Set("apikey", key)
	// Only the legacy service_role key is a JWT. An sb_secret_ key goes in the
	// apikey header alone; as a bearer token it is rejected.
	if strings.HasPrefix(key, "eyJ") {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	for name, value := range headers {
		req.Header.Set(name, value)
	}

	res, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("storage request: %w", err)
	}
	defer res.Body.Close()
	answer, _ := io.ReadAll(io.LimitReader(res.Body, 4<<10))
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return &apiError{status: res.StatusCode, body: string(answer)}
	}
	return nil
}

func (s *Storage) base() string {
	return strings.TrimRight(s.src.Get().Storage.SupabaseURL, "/") + "/storage/v1"
}

type apiError struct {
	status int
	body   string
}

func (e *apiError) Error() string {
	return fmt.Sprintf("supabase storage answered HTTP %d: %s", e.status, e.body)
}

func isMissingBucket(err error) bool {
	apiErr, ok := err.(*apiError)
	return ok && strings.Contains(strings.ToLower(apiErr.body), "bucket not found")
}
