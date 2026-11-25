package httpserver

import (
	"net/http"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 9110 §9.1: a method the server does not recognise is answered 501, on
// every route, rather than 405 without the Allow header §15.5.6 requires.
func TestUnrecognisedMethodIsNotImplemented(t *testing.T) {
	r := newDiscoveryRouter(t)
	for _, target := range []string{"/dav/calendars/1/", "/dav/calendars/1/event.ics", "/dav/", "/.well-known/caldav", "/healthz", "/calendars", "/api/calendars"} {
		for _, method := range []string{"FOO", "propfind", "SEARCH", "BREW"} {
			rec := serveTarget(r, method, target, nil)

			if rec.Code != http.StatusNotImplemented {
				t.Fatalf("%s %s = %d, want 501", method, target, rec.Code)
			}
		}
	}
}

// authenticatedDAVRouter is a router whose DAV routes accept every request as
// user 1.
func authenticatedDAVRouter(t *testing.T) http.Handler {
	t.Helper()
	db, _, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return NewRouterWithOptions(&config.Config{BaseURL: "http://localhost:8080"}, store.New(db), nil, RouterOptions{
		DAVAuthMiddleware: func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				next.ServeHTTP(w, r.WithContext(auth.WithUser(r.Context(), &store.User{ID: 1})))
			})
		},
	})
}

// RFC 9110 §15.5.6: a recognised method the resource does not serve is a 405
// whose Allow names exactly the methods it does, the set OPTIONS advertises
// for it rather than chi's list of every method routed under /dav.
func TestRecognisedMethodThePathDoesNotServeCarriesAllow(t *testing.T) {
	r := authenticatedDAVRouter(t)
	for _, tc := range []struct {
		method, target string
		wantAllow      string
	}{
		{http.MethodPost, "/dav/calendars/1/", "OPTIONS, PROPFIND, PROPPATCH, MKCALENDAR, DELETE, REPORT, COPY, MOVE, LOCK, UNLOCK, ACL"},
		{http.MethodPost, "/dav/calendars/1/event.ics", "OPTIONS, HEAD, GET, PROPFIND, PROPPATCH, MKCALENDAR, PUT, DELETE, REPORT, COPY, MOVE, LOCK, UNLOCK, ACL"},
		{http.MethodPatch, "/dav/addressbooks/1/card.vcf", "OPTIONS, HEAD, GET, PROPFIND, PROPPATCH, PUT, DELETE, REPORT, COPY, MOVE, LOCK, UNLOCK, ACL"},
		{http.MethodPost, "/dav/principals/1/", "OPTIONS, PROPFIND, REPORT, LOCK, UNLOCK, ACL"},
		{http.MethodTrace, "/dav/", "OPTIONS, PROPFIND, REPORT, LOCK, UNLOCK, ACL"},
	} {
		t.Run(tc.method+" "+tc.target, func(t *testing.T) {
			rec := serveTarget(r, tc.method, tc.target, nil)

			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("%s %s = %d, want 405", tc.method, tc.target, rec.Code)
			}
			if got := strings.Join(rec.Header().Values("Allow"), ", "); got != tc.wantAllow {
				t.Fatalf("Allow = %q, want %q", got, tc.wantAllow)
			}
		})
	}
}

func TestRecognisedMethodOutsideDAVCarriesChisAllow(t *testing.T) {
	rec := serveTarget(newDiscoveryRouter(t), http.MethodPost, "/healthz", nil)

	if rec.Code != http.StatusMethodNotAllowed || !strings.Contains(strings.Join(rec.Header().Values("Allow"), ","), "GET") {
		t.Fatalf("POST /healthz = %d Allow %v, want 405 naming GET", rec.Code, rec.Header().Values("Allow"))
	}
}
