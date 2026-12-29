// Package postimage keeps our own copy of post images. The links Instagram
// returns expire after a few days, so the website cannot rely on them.
package postimage

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/instagram"
	"event/ingestion-service/internal/repositories/igrawpost"
)

const (
	// runLimit caps the copies per run, so the first backfill cannot hold a
	// processing run open for long.
	runLimit    = 300
	concurrency = 4
	// retryAfter is how long a post waits after a failed attempt.
	retryAfter      = 12 * time.Hour
	downloadTimeout = 30 * time.Second
	maxImageBytes   = 15 << 20

	// shrunkFolder holds the images as stored today. Full-size copies from
	// before shrinking sit directly in fullSizeFolder.
	fullSizeFolder = "posts/"
	shrunkFolder   = "posts/w800/"

	// Looking up a fresh link pages back through an account's posts.
	lookupPageSize = 50
	lookupMaxPages = 10
)

type Repository interface {
	ListWithoutImage(ctx context.Context, retryBefore time.Time) ([]igrawpost.PostImage, error)
	SetImage(ctx context.Context, id int64, imageURL string) error
	MarkImageChecked(ctx context.Context, id int64) error
}

type MediaPager interface {
	DiscoverMediaPage(ctx context.Context, username string, limit int, after string) (*instagram.DiscoveryResult, error)
}

type Storage interface {
	Delete(ctx context.Context, path string) error
	Upload(ctx context.Context, path, contentType string, data []byte) (string, error)
}

type Service struct {
	src     config.Source
	repo    Repository
	pager   MediaPager
	storage Storage
	client  *http.Client
	logger  *logging.TLogger

	// mu keeps a processing run and a food run from copying the same images.
	mu sync.Mutex
}

func NewService(cfg config.Source, repo Repository, pager MediaPager, storage Storage) *Service {
	return &Service{
		src:     cfg,
		repo:    repo,
		pager:   pager,
		storage: storage,
		client:  &http.Client{Timeout: downloadTimeout},
		logger:  logging.New(logging.LayerService),
	}
}

// Summary counts what one pass did.
type Summary struct {
	Saved  int
	Failed int
	// LookupErrors says, per account, why Instagram gave no fresh links.
	LookupErrors map[string]string
}

type job struct {
	post igrawpost.PostImage
	link string
}

// KeepPending copies the images of event and food posts that have none in our storage.
// Copies made before images were shrunk are replaced by a small one as well.
// Posts whose link still works are copied straight away. For an unfinished
// event whose link expired, Instagram is asked for a fresh one first.
//
// It returns an error only when the pass as a whole cannot go on, such as a
// wrong storage key. Posts it did not get to stay pending.
func (s *Service) KeepPending(ctx context.Context) (*Summary, error) {
	summary := &Summary{}
	if !s.src.Get().Storage.Enabled() {
		return summary, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	logger := s.logger.SetContext("service.postImage.keepPending", logging.SetContextOptions{Silent: true})

	now := time.Now()
	posts, err := s.repo.ListWithoutImage(ctx, now.Add(-retryAfter))
	if err != nil {
		return nil, err
	}

	var jobs []job
	expired := map[string][]igrawpost.PostImage{}
	lookups := 0
	for _, post := range posts {
		if len(jobs)+lookups >= runLimit {
			break
		}
		// Already copied, but at full size: our own copy is the source.
		if post.ImageURL != nil {
			jobs = append(jobs, job{post, *post.ImageURL})
			continue
		}
		link := imageLink(post.MediaType, deref(post.ThumbnailURL), deref(post.MediaURL))
		switch {
		case link != "" && !linkExpired(link, now):
			jobs = append(jobs, job{post, link})
		case post.Unfinished && post.SourceActive:
			expired[post.Username] = append(expired[post.Username], post)
			lookups++
		}
	}
	if len(jobs) == 0 && lookups == 0 {
		return summary, nil
	}

	for username, wanted := range expired {
		found, missing, err := s.lookUp(ctx, username, wanted)
		jobs = append(jobs, found...)
		if err != nil {
			if summary.LookupErrors == nil {
				summary.LookupErrors = map[string]string{}
			}
			summary.LookupErrors[username] = err.Error()
			logger.Warn(logging.Meta{Message: "Could not look up fresh image links", Data: map[string]any{"username": username}, Error: err})
			// Rate limit or dead token: every other account would fail too.
			if instagram.IsFatal(err) || ctx.Err() != nil {
				break
			}
		}
		for _, post := range missing {
			summary.Failed++
			if err := s.repo.MarkImageChecked(ctx, post.ID); err != nil {
				return summary, err
			}
		}
	}

	err = s.copyAll(ctx, logger, jobs, summary)
	return summary, err
}

// lookUp pages back through an account until every wanted post turned up, or
// the pages are older than all of them. Missing posts were deleted or lie
// beyond the last page tried; on a fatal error none are reported missing,
// because nothing was learned about them.
func (s *Service) lookUp(ctx context.Context, username string, wanted []igrawpost.PostImage) (found []job, missing []igrawpost.PostImage, err error) {
	pending := make(map[string]igrawpost.PostImage, len(wanted))
	oldest := wanted[0].PostedAt
	for _, post := range wanted {
		pending[post.IgMediaID] = post
		if post.PostedAt.Before(oldest) {
			oldest = post.PostedAt
		}
	}

	cursor := ""
	for page := 0; page < lookupMaxPages && len(pending) > 0; page++ {
		result, pageErr := s.pager.DiscoverMediaPage(ctx, username, lookupPageSize, cursor)
		if pageErr != nil {
			if instagram.IsFatal(pageErr) || ctx.Err() != nil {
				return found, nil, pageErr
			}
			err = pageErr
			break
		}

		pastOldest := true
		for _, media := range result.Media {
			if !media.Timestamp.Before(oldest) {
				pastOldest = false
			}
			post, ok := pending[media.ID]
			if !ok {
				continue
			}
			if link := imageLink(media.MediaType, media.ThumbnailURL, media.MediaURL); link != "" {
				found = append(found, job{post, link})
				delete(pending, media.ID)
			}
		}
		if pastOldest || result.NextCursor == "" {
			break
		}
		cursor = result.NextCursor
	}

	for _, post := range pending {
		missing = append(missing, post)
	}
	return found, missing, err
}

// copyAll runs the copies on a small worker pool. A failed download only costs
// that post; a failed upload stops the pass, since the next one would most
// likely fail the same way. Posts not reached stay pending.
func (s *Service) copyAll(ctx context.Context, logger *logging.TLogger, jobs []job, summary *Summary) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		semaphore = make(chan struct{}, concurrency)
	)
	for _, next := range jobs {
		semaphore <- struct{}{}
		if ctx.Err() != nil {
			<-semaphore
			break
		}
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			defer func() { <-semaphore }()

			data, err := s.download(ctx, j.link, maxWidth)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				logger.Warn(logging.Meta{Message: "Could not download post image", Data: map[string]any{"raw_post_id": j.post.ID}, Error: err})
				if err := s.repo.MarkImageChecked(ctx, j.post.ID); err != nil {
					cancel(err)
				}
				mu.Lock()
				summary.Failed++
				mu.Unlock()
				return
			}

			imageURL, err := s.storage.Upload(ctx, shrunkFolder+j.post.IgMediaID+".jpg", "image/jpeg", data)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				// Set this post aside, so a file that can never be uploaded does
				// not stop every later pass at the same spot.
				if markErr := s.repo.MarkImageChecked(ctx, j.post.ID); markErr != nil {
					logger.Warn(logging.Meta{Message: "Could not set the post aside", Data: map[string]any{"raw_post_id": j.post.ID}, Error: markErr})
				}
				cancel(fmt.Errorf("upload post image: %w", err))
				return
			}
			if err := s.repo.SetImage(ctx, j.post.ID, imageURL); err != nil {
				cancel(err)
				return
			}
			// The first copies were full size. Once the post points at the small
			// one, the old file is only taking up space.
			if old, ok := fullSizePath(deref(j.post.ImageURL)); ok {
				if err := s.storage.Delete(ctx, old); err != nil && ctx.Err() == nil {
					logger.Warn(logging.Meta{Message: "Could not delete the full-size image", Data: map[string]any{"raw_post_id": j.post.ID, "path": old}, Error: err})
				}
			}
			mu.Lock()
			summary.Saved++
			mu.Unlock()
		}(next)
	}
	wg.Wait()
	return context.Cause(ctx)
}

// download fetches the picture behind link, shrunk to at most widest pixels wide.
func (s *Service) download(ctx context.Context, link string, widest int) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, link, nil)
	if err != nil {
		return nil, fmt.Errorf("build image request: %w", err)
	}
	res, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("download image: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("download image: HTTP %d", res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxImageBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read image: %w", err)
	}
	if len(data) > maxImageBytes {
		return nil, fmt.Errorf("image is larger than %d bytes", maxImageBytes)
	}
	return shrink(data, widest)
}

// imageLink picks the picture of a post. A video's media_url is the video file
// itself, so only its thumbnail will do.
func imageLink(mediaType, thumbnailURL, mediaURL string) string {
	if thumbnailURL != "" {
		return thumbnailURL
	}
	if mediaType == "VIDEO" {
		return ""
	}
	return mediaURL
}

// fullSizePath is the bucket path of a full-size copy, if that is what
// imageURL points at.
func fullSizePath(imageURL string) (string, bool) {
	_, file, found := strings.Cut(imageURL, "/"+fullSizeFolder)
	if !found || file == "" || strings.Contains(file, "/") {
		return "", false
	}
	return fullSizeFolder + file, true
}

// linkExpired reads the expiry Instagram signs into its links: oe, unix seconds
// in hex. A link without one is assumed to work; the download will tell.
func linkExpired(link string, now time.Time) bool {
	parsed, err := url.Parse(link)
	if err != nil {
		return true
	}
	expiry, err := strconv.ParseInt(parsed.Query().Get("oe"), 16, 64)
	return err == nil && !now.Before(time.Unix(expiry, 0))
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}
