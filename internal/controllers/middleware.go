package controllers

import (
	"crypto/subtle"
	"net/http"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
)

const adminAPIKeyHeader = "x-api-key"

var middlewareLogger = logging.New(logging.LayerMiddleware)

// AuthenticateAdmin checks the admin API key, mirroring authenticateAdmin in
// blaze-backend. The comparison is constant time so the key cannot be
// recovered by timing the response. Shared by every admin route — ingestion's
// and processing's alike.
//
// An unset key never authenticates, so a service booted without ADMIN_API_KEY
// cannot be triggered even if the route were somehow reachable.
func AuthenticateAdmin(r *http.Request, cfg *config.Configurations) bool {
	logger := middlewareLogger.SetContext("middleware.admin.authenticate", logging.SetContextOptions{Silent: true})

	presented := r.Header.Get(adminAPIKeyHeader)
	secret := cfg.Admin.APIKey

	if presented == "" || secret == "" {
		logger.Warn(logging.Meta{Message: "Admin authentication rejected, missing key"})
		return false
	}

	// ConstantTimeCompare returns 0 for differing lengths without leaking more.
	return subtle.ConstantTimeCompare([]byte(presented), []byte(secret)) == 1
}

const adminActorHeader = "x-admin-actor"

// AdminActor is who pressed the button, as forwarded by core-api. It is only
// trusted because it arrives on a request that already passed
// AuthenticateAdmin: anyone holding the admin key could claim any name.
func AdminActor(r *http.Request) string {
	actor := r.Header.Get(adminActorHeader)
	if len(actor) > 320 {
		actor = actor[:320]
	}
	return actor
}
