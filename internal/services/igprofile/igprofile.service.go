// Package igprofile looks up one Instagram account, so an admin can add it by
// username alone.
package igprofile

import (
	"context"

	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/instagram"
)

type ProfileFinder interface {
	DiscoverProfile(ctx context.Context, username string) (*instagram.Profile, error)
}

type AvatarKeeper interface {
	KeepAvatar(ctx context.Context, igUserID, link string) (string, error)
}

type Service struct {
	finder  ProfileFinder
	avatars AvatarKeeper
	logger  *logging.TLogger
}

func NewService(finder ProfileFinder, avatars AvatarKeeper) *Service {
	return &Service{finder: finder, avatars: avatars, logger: logging.New(logging.LayerService)}
}

type Profile struct {
	Username string  `json:"username"`
	Name     *string `json:"name"`
	// ProfileImageURL is our own copy.
	ProfileImageURL *string `json:"profile_image_url"`
}

// Fetch looks the account up and copies its picture. A picture that cannot be
// copied is left out: the account itself was found.
func (s *Service) Fetch(ctx context.Context, username string) (*Profile, error) {
	logger := s.logger.SetContext("service.igProfile.fetch", logging.SetContextOptions{Silent: true})

	found, err := s.finder.DiscoverProfile(ctx, username)
	if err != nil {
		logger.Warn(logging.Meta{Message: "Instagram profile lookup failed", Data: map[string]any{"username": username}, Error: err})
		return nil, err
	}
	profile := &Profile{Username: found.Username, Name: optional(found.Name)}
	if found.PictureURL == "" {
		return profile, nil
	}
	saved, err := s.avatars.KeepAvatar(ctx, found.IGUserID, found.PictureURL)
	if err != nil {
		logger.Warn(logging.Meta{Message: "Could not copy the profile picture", Data: map[string]any{"username": username}, Error: err})
		return profile, nil
	}
	profile.ProfileImageURL = optional(saved)
	return profile, nil
}

func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}
