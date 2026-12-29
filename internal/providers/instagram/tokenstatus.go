package instagram

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"event/ingestion-service/internal/config"
	"event/ingestion-service/internal/logging"
)

// TokenState says whether Instagram can be used right now.
type TokenState string

const (
	// TokenUnknown: not checked yet, or Instagram could not answer (rate limit,
	// outage). Says nothing about the token itself.
	TokenUnknown  TokenState = "unknown"
	TokenOK       TokenState = "ok"
	TokenUnusable TokenState = "unusable"
)

// Why a token is unusable. Each one is fixed differently.
const (
	ReasonMissing    = "missing"
	ReasonRejected   = "rejected"
	ReasonPermission = "permission"
)

const (
	// tokenRecheckAfter spaces the background checks while the state is not ok.
	tokenRecheckAfter = 15 * time.Minute
	tokenCheckTimeout = 30 * time.Second
)

// TokenStatus is what the admin page shows. It never carries the token.
type TokenStatus struct {
	State   TokenState `json:"state"`
	Reason  string     `json:"reason,omitempty"`
	Code    int        `json:"code,omitempty"`
	Message string     `json:"message,omitempty"`
	// Since is when the current state began.
	Since     *time.Time `json:"since"`
	CheckedAt *time.Time `json:"checked_at"`
}

// tokenHealth remembers what the latest answers from Instagram said about the
// token. It belongs to one set of credentials: once an admin saves new ones,
// everything learned about the old ones stops counting.
type tokenHealth struct {
	mu       sync.Mutex
	creds    config.InstagramConfigurations
	status   TokenStatus
	checking sync.Mutex
}

// credentials drops the settings that have no bearing on whether calls work.
func credentials(cfg config.InstagramConfigurations) config.InstagramConfigurations {
	cfg.MediaLimit = 0
	return cfg
}

// TokenStatus reports the state of the credentials in force right now.
func (p *Instagram) TokenStatus() TokenStatus {
	p.health.mu.Lock()
	defer p.health.mu.Unlock()
	if p.health.creds != credentials(p.cfg().Instagram) {
		return TokenStatus{State: TokenUnknown}
	}
	return p.health.status
}

// record learns from the outcome of a call made with used. isCheck marks the
// /me check, which proves the token is valid but not that it has the
// permissions Business Discovery needs.
func (p *Instagram) record(used config.InstagramConfigurations, err error, isCheck bool) {
	if errors.Is(err, context.Canceled) {
		return
	}
	used = credentials(used)

	p.health.mu.Lock()
	defer p.health.mu.Unlock()
	// A slow call that started before an admin replaced the token must not
	// condemn the new one.
	if used != credentials(p.cfg().Instagram) {
		return
	}
	if p.health.creds != used {
		p.health.creds = used
		p.health.status = TokenStatus{State: TokenUnknown}
	}

	now := time.Now()
	previous := p.health.status
	next := previous
	next.CheckedAt = &now

	var apiErr *APIError
	switch {
	case err == nil:
		if isCheck && previous.Reason == ReasonPermission {
			break
		}
		next = TokenStatus{State: TokenOK, CheckedAt: &now}
	case IsTokenRejected(err) && errors.As(err, &apiErr):
		next = TokenStatus{State: TokenUnusable, Reason: rejectionReason(used, apiErr.Code), Code: apiErr.Code, Message: apiErr.Message, CheckedAt: &now}
	}

	next.Since = previous.Since
	if next.State != previous.State || next.Since == nil {
		next.Since = &now
	}
	p.health.status = next

	if next.State == previous.State {
		return
	}
	logger := p.logger.SetContext("provider.instagram.tokenStatus", logging.SetContextOptions{Silent: true})
	switch next.State {
	case TokenUnusable:
		logger.Error(logging.Meta{
			Message: "Instagram is not usable: ingestion cannot fetch posts until this is fixed, everything else keeps running. " + RemediationHint(next.Code),
			Data:    map[string]any{"reason": next.Reason, "code": next.Code},
			Error:   err,
		})
	case TokenOK:
		logger.Info(logging.Meta{Message: "Instagram access token works"})
	}
}

func rejectionReason(used config.InstagramConfigurations, code int) string {
	switch {
	case used.AccessToken == "":
		return ReasonMissing
	case code == 190:
		return ReasonRejected
	default:
		return ReasonPermission
	}
}

// CheckTokenIfDue asks Instagram about the token when the credentials in force
// were never checked, or when they were not ok a while ago. A working token is
// left alone: every real call reports on it anyway. It does nothing while
// another check is under way.
func (p *Instagram) CheckTokenIfDue(ctx context.Context) {
	if !p.health.checking.TryLock() {
		return
	}
	defer p.health.checking.Unlock()

	status := p.TokenStatus()
	if status.State == TokenOK || (status.CheckedAt != nil && time.Since(*status.CheckedAt) < tokenRecheckAfter) {
		return
	}

	checkCtx, cancel := context.WithTimeout(ctx, tokenCheckTimeout)
	defer cancel()
	if err := p.VerifyToken(checkCtx); err != nil && !IsTokenRejected(err) && ctx.Err() == nil {
		p.logger.SetContext("provider.instagram.checkToken", logging.SetContextOptions{Silent: true}).
			Warn(logging.Meta{Message: "Could not check the Instagram access token", Error: err})
	}
}

// withoutToken keeps the token out of messages: Meta quotes a malformed one
// back, and messages end up in logs, run history and the admin page.
func withoutToken(message, token string) string {
	if token == "" {
		return message
	}
	return strings.ReplaceAll(message, token, "[token]")
}
