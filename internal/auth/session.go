package auth

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"net/http"
	"net/url"
	"sync"
	"time"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/http/clientip"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/util"
)

const (
	sessionCookieName = "calcard_session"
	sessionDuration   = 7 * 24 * time.Hour

	// lastSeenThrottle is the minimum age of last_seen_at before a request
	// rewrites it. The column only feeds the Sessions page, which shows it at
	// minute resolution, and no expiry or idle timeout is derived from it, so
	// a minute of staleness is invisible.
	lastSeenThrottle = time.Minute
	// lastSeenTouchTimeout bounds the background write so a slow database
	// cannot pile up goroutines waiting on pool connections.
	lastSeenTouchTimeout = 5 * time.Second
)

type SessionManager struct {
	cfg            *config.Config
	store          *store.Store
	secure         bool
	trustedProxies clientip.TrustedProxies

	// touchMu guards the touch claims: session ID to when this process last
	// started a last_seen_at write for it. Every request for one stale session
	// loads the same stale row, and the claim makes only the first of them write.
	touchMu            sync.Mutex
	touchClaims        map[string]time.Time
	touchClaimsSweptAt time.Time
	pendingTouches     sync.WaitGroup
}

func NewSessionManager(cfg *config.Config, st *store.Store) *SessionManager {
	secure := true
	if base, err := url.Parse(cfg.BaseURL); err == nil && base.Scheme != "https" {
		secure = false
	}

	return &SessionManager{
		cfg:            cfg,
		store:          st,
		secure:         secure,
		trustedProxies: clientip.NewTrustedProxies(cfg.TrustedProxies),
	}
}

func (m *SessionManager) Issue(ctx context.Context, w http.ResponseWriter, r *http.Request, userID int64) error {
	sessionID, err := generateSessionID()
	if err != nil {
		return err
	}

	var userAgent, ipAddress *string
	if ua := r.UserAgent(); ua != "" {
		userAgent = util.StrPtr(ua)
	}
	if ip := m.getClientIP(r); ip != "" {
		ipAddress = util.StrPtr(ip)
	}

	expiresAt := time.Now().Add(sessionDuration)

	_, err = m.store.Sessions.Create(ctx, store.Session{
		ID:        sessionID,
		UserID:    userID,
		UserAgent: userAgent,
		IPAddress: ipAddress,
		ExpiresAt: expiresAt,
	})
	if err != nil {
		return err
	}

	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    sessionID,
		Path:     "/",
		Expires:  expiresAt,
		HttpOnly: true,
		Secure:   m.secure,
		SameSite: http.SameSiteLaxMode,
	})
	return nil
}

func (m *SessionManager) Clear(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	if c, err := r.Cookie(sessionCookieName); err == nil && c.Value != "" {
		_ = m.store.Sessions.Delete(ctx, c.Value)
	}

	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookieName,
		Value:    "",
		Path:     "/",
		Expires:  time.Unix(0, 0),
		HttpOnly: true,
		Secure:   m.secure,
		SameSite: http.SameSiteLaxMode,
	})
}

func (m *SessionManager) GetSession(ctx context.Context, r *http.Request) (*store.Session, error) {
	c, err := r.Cookie(sessionCookieName)
	if err != nil {
		return nil, nil
	}
	if c.Value == "" {
		return nil, nil
	}

	session, err := m.store.Sessions.GetByID(ctx, c.Value)
	if err != nil {
		return nil, err
	}
	if session == nil {
		return nil, nil
	}

	m.touchLastSeenThrottled(session)

	return session, nil
}

// touchLastSeenThrottled records session activity off the request path, at
// most once per lastSeenThrottle per session. The write runs on a context
// detached from the request, which has usually finished by then, but bounded so
// it cannot hold a connection indefinitely.
func (m *SessionManager) touchLastSeenThrottled(session *store.Session) {
	now := time.Now()
	if now.Sub(session.LastSeenAt) < lastSeenThrottle {
		return
	}
	id := session.ID
	if !m.claimTouch(id, now) {
		return
	}
	m.pendingTouches.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), lastSeenTouchTimeout)
		defer cancel()
		if err := m.store.Sessions.TouchLastSeen(ctx, id); err != nil {
			m.releaseTouch(id, now)
		}
	})
}

// claimTouch reports whether the caller should write last_seen_at for id, and
// if so records the claim. Claims older than lastSeenThrottle are swept at most
// once per throttle period, so the map holds only sessions touched recently.
func (m *SessionManager) claimTouch(id string, now time.Time) bool {
	m.touchMu.Lock()
	defer m.touchMu.Unlock()
	if claimedAt, ok := m.touchClaims[id]; ok && now.Sub(claimedAt) < lastSeenThrottle {
		return false
	}
	if m.touchClaims == nil {
		m.touchClaims = make(map[string]time.Time)
	}
	if now.Sub(m.touchClaimsSweptAt) >= lastSeenThrottle {
		for claimedID, claimedAt := range m.touchClaims {
			if now.Sub(claimedAt) >= lastSeenThrottle {
				delete(m.touchClaims, claimedID)
			}
		}
		m.touchClaimsSweptAt = now
	}
	m.touchClaims[id] = now
	return true
}

// releaseTouch drops the claim a failed write made, so the next request retries
// instead of waiting out the throttle on a write that never happened.
func (m *SessionManager) releaseTouch(id string, claimedAt time.Time) {
	m.touchMu.Lock()
	defer m.touchMu.Unlock()
	if m.touchClaims[id].Equal(claimedAt) {
		delete(m.touchClaims, id)
	}
}

// CurrentUserID returns the user and session r's session cookie names, and ok
// false when it names no live session. A cookie value PostgreSQL refuses, such
// as one that is not valid UTF-8, names no session either. Any other failure
// to read the session is returned: it says nothing about whether the visitor
// is logged in.
func (m *SessionManager) CurrentUserID(ctx context.Context, r *http.Request) (userID int64, sessionID string, ok bool, err error) {
	session, err := m.GetSession(ctx, r)
	if err != nil && !store.IsDataError(err) {
		return 0, "", false, err
	}
	if session == nil {
		return 0, "", false, nil
	}
	return session.UserID, session.ID, true, nil
}

func generateSessionID() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func (m *SessionManager) getClientIP(r *http.Request) string {
	return m.trustedProxies.ClientIP(r)
}
