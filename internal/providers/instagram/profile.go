package instagram

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
)

// Profile is what an account shows about itself.
type Profile struct {
	IGUserID string
	Username string
	// Name is the display name. Empty when the account has not set one.
	Name string
	// PictureURL is a signed CDN link that expires after a few days.
	PictureURL string
}

type profileResponse struct {
	BusinessDiscovery *struct {
		ID                string `json:"id"`
		Username          string `json:"username"`
		Name              string `json:"name"`
		ProfilePictureURL string `json:"profile_picture_url"`
	} `json:"business_discovery"`
}

// DiscoverProfile looks up one account without its posts. An account that does
// not exist, or is not a Business or Creator account, is an ErrPermanent.
//
// username goes into a field expression as is, so the caller must have checked it.
func (p *Instagram) DiscoverProfile(ctx context.Context, username string) (*Profile, error) {
	query := url.Values{}
	query.Set("fields", fmt.Sprintf("business_discovery.username(%s){id,username,name,profile_picture_url}", username))
	// One snapshot for the whole call: an admin may replace the token meanwhile.
	creds := p.cfg().Instagram
	endpoint := fmt.Sprintf("%s/%s/%s?%s", p.baseURL, creds.APIVersion, creds.UserID, query.Encode())

	body, err := p.call(ctx, creds, endpoint)
	p.record(creds, err, false)
	if err != nil {
		return nil, err
	}

	var payload profileResponse
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, &APIError{Kind: ErrTransient, Message: fmt.Sprintf("decode profile response: %v", err), Err: err}
	}
	found := payload.BusinessDiscovery
	if found == nil || found.ID == "" || found.Username == "" {
		return nil, &APIError{
			Kind:    ErrPermanent,
			Code:    110,
			Message: fmt.Sprintf("business_discovery returned no data for %q (not a business or creator account)", username),
		}
	}
	return &Profile{IGUserID: found.ID, Username: found.Username, Name: found.Name, PictureURL: found.ProfilePictureURL}, nil
}
