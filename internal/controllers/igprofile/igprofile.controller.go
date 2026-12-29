package igprofile

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/controllers"
	"event/ingestion-service/internal/logging"
	"event/ingestion-service/internal/providers/instagram"
	igprofileservice "event/ingestion-service/internal/services/igprofile"
)

// fetchTimeout leaves room to answer within the server's 15 s write timeout.
const fetchTimeout = 12 * time.Second

// The username goes into a Graph API field expression, so nothing outside
// Instagram's own character set may pass.
var usernamePattern = regexp.MustCompile(`^[A-Za-z0-9._]{1,30}$`)

type Fetcher interface {
	Fetch(ctx context.Context, username string) (*igprofileservice.Profile, error)
}

type Controller struct {
	src     config.Source
	service Fetcher
	logger  *logging.TLogger
}

func NewController(cfg config.Source, service Fetcher) *Controller {
	return &Controller{src: cfg, service: service, logger: logging.New(logging.LayerController)}
}

type errorResponse struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Fetch backs POST /api/v1/admin/instagram/profile?username=. POST, because it
// stores a copy of the picture.
func (c *Controller) Fetch(w http.ResponseWriter, r *http.Request) {
	logger := c.logger.SetContext("controller.igProfile.fetch", logging.SetContextOptions{Silent: true})

	if !controllers.AuthenticateAdmin(r, c.src.Get()) {
		logger.Warn(logging.Meta{Message: "Invalid admin key"})
		respond(w, logger, http.StatusUnauthorized, errorResponse{"unauthorized", "Invalid admin key"})
		return
	}
	username := r.URL.Query().Get("username")
	if !usernamePattern.MatchString(username) {
		respond(w, logger, http.StatusBadRequest, errorResponse{"invalid_username", "username is not a valid Instagram username"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), fetchTimeout)
	defer cancel()
	profile, err := c.service.Fetch(ctx, username)
	if err != nil {
		status, body := describe(err)
		respond(w, logger, status, body)
		return
	}
	respond(w, logger, http.StatusOK, profile)
}

// describe never answers 404: core-api reads that as this route not existing.
func describe(err error) (int, errorResponse) {
	var apiErr *instagram.APIError
	switch {
	case !errors.As(err, &apiErr):
		return http.StatusServiceUnavailable, errorResponse{"ig_unavailable", "Instagram did not answer in time"}
	case instagram.IsTokenRejected(err):
		return http.StatusServiceUnavailable, errorResponse{"ig_token_rejected", apiErr.Message}
	case apiErr.Kind == instagram.ErrPermanent:
		return http.StatusUnprocessableEntity, errorResponse{"ig_account_not_found", apiErr.Message}
	case apiErr.Kind == instagram.ErrFatal:
		return http.StatusServiceUnavailable, errorResponse{"ig_rate_limited", apiErr.Message}
	default:
		return http.StatusServiceUnavailable, errorResponse{"ig_unavailable", apiErr.Message}
	}
}

func respond(w http.ResponseWriter, logger *logging.TLogger, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(body); err != nil {
		logger.Error(logging.Meta{Message: "Failed to write response", Error: err})
	}
}
