package postimage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
)

const (
	avatarFolder = "avatars/"
	avatarWidth  = 320
)

// KeepAvatar copies an account's profile picture to our storage and returns its
// permanent link, or "" when storage is not set up.
//
// Files are cached for a year, so a changed picture needs a new path. The path
// of Instagram's link names the picture; only the signed query varies.
func (s *Service) KeepAvatar(ctx context.Context, igUserID, link string) (string, error) {
	if !s.src.Get().Storage.Enabled() {
		return "", nil
	}
	parsed, err := url.Parse(link)
	if err != nil {
		return "", fmt.Errorf("parse profile picture link: %w", err)
	}
	data, err := s.download(ctx, link, avatarWidth)
	if err != nil {
		return "", err
	}
	version := sha256.Sum256([]byte(parsed.Path))
	path := avatarFolder + igUserID + "-" + hex.EncodeToString(version[:6]) + ".jpg"
	return s.storage.Upload(ctx, path, "image/jpeg", data)
}
