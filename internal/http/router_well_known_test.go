package httpserver

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

// newDiscoveryRouter is a router whose DAV routes refuse every request, the
// state in which only the unauthenticated discovery routes can answer.
func newDiscoveryRouter(t *testing.T) http.Handler {
	t.Helper()
	db, _, err := sqlmock.New()
	if err != nil {
		t.Fatalf("sqlmock.New() error = %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return NewRouter(&config.Config{BaseURL: "http://localhost:8080"}, store.New(db), nil)
}

func serveTarget(r http.Handler, method, target string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, nil)
	for name, value := range header {
		req.Header.Set(name, value)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

// RFC 6764 §5: the well-known URIs redirect every method a discovery probe
// uses, with or without credentials, to the context path. RFC 9110 §9.1 makes
// HEAD one of them.
func TestWellKnownRedirectsDiscoveryMethods(t *testing.T) {
	r := newDiscoveryRouter(t)
	credentials := map[string]map[string]string{
		"anonymous":           nil,
		"credentials":         {"Authorization": "Basic dXNlcjpwYXNz"},
		"unusable credential": {"Authorization": "Bearer not-a-token"},
	}
	for _, service := range []string{"caldav", "carddav"} {
		for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodOptions, "PROPFIND"} {
			for name, header := range credentials {
				t.Run(service+"/"+method+"/"+name, func(t *testing.T) {
					rec := serveTarget(r, method, "/.well-known/"+service, header)

					if rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != "/dav/" {
						t.Fatalf("%s /.well-known/%s = %d %q, want 301 to /dav/", method, service, rec.Code, rec.Header().Get("Location"))
					}
				})
			}
		}
	}
}

// RFC 6764 §5: Cache-Control on the redirect keeps a client from pinning the
// context path on a 301 that is otherwise cacheable indefinitely.
func TestDiscoveryRedirectsCarryCacheControl(t *testing.T) {
	r := newDiscoveryRouter(t)
	for _, tc := range []struct{ method, target string }{
		{http.MethodGet, "/.well-known/caldav"},
		{http.MethodHead, "/.well-known/caldav"},
		{"PROPFIND", "/.well-known/carddav"},
		{http.MethodOptions, "/.well-known/carddav"},
		{"PROPFIND", "/"},
		{"PROPFIND", "/calendar/foo"},
		{"PROPFIND", "/principals/user"},
	} {
		t.Run(tc.method+" "+tc.target, func(t *testing.T) {
			rec := serveTarget(r, tc.method, tc.target, nil)

			if rec.Code != http.StatusMovedPermanently {
				t.Fatalf("%s %s = %d, want 301", tc.method, tc.target, rec.Code)
			}
			if got := rec.Header().Get("Cache-Control"); got == "" {
				t.Fatalf("%s %s redirect carries no Cache-Control", tc.method, tc.target)
			}
		})
	}
}

func TestLegacyDiscoveryRedirects(t *testing.T) {
	r := newDiscoveryRouter(t)
	for _, tc := range []struct{ target, location string }{
		{"/", "/dav/"},
		{"/calendar/foo", "/dav/"},
		{"/principals/user", "/dav/principals/"},
	} {
		rec := serveTarget(r, "PROPFIND", tc.target, nil)

		if rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != tc.location {
			t.Fatalf("PROPFIND %s = %d %q, want 301 to %s", tc.target, rec.Code, rec.Header().Get("Location"), tc.location)
		}
	}
}

// RFC 9110 §15.5.6: a 405 names the methods the resource supports.
func TestWellKnownRefusesOtherMethodsWithAllow(t *testing.T) {
	r := newDiscoveryRouter(t)
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, "REPORT", "PROPPATCH"} {
		t.Run(method, func(t *testing.T) {
			rec := serveTarget(r, method, "/.well-known/caldav", nil)

			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("%s /.well-known/caldav = %d, want 405", method, rec.Code)
			}
			allow := strings.Join(rec.Header().Values("Allow"), ",")
			for _, want := range []string{"GET", "HEAD", "OPTIONS", "PROPFIND"} {
				if !strings.Contains(allow, want) {
					t.Fatalf("Allow = %q, want it to name %s", allow, want)
				}
			}
			if strings.Contains(allow, method) {
				t.Fatalf("Allow = %q names the refused %s", allow, method)
			}
		})
	}
}

// The well-known URI is the path alone: a query string is ignored, and a
// trailing slash names another resource, which does not exist.
func TestWellKnownSpellingVariants(t *testing.T) {
	r := newDiscoveryRouter(t)

	rec := serveTarget(r, http.MethodGet, "/.well-known/caldav?x=1", nil)
	if rec.Code != http.StatusMovedPermanently || rec.Header().Get("Location") != "/dav/" {
		t.Fatalf("GET with a query string = %d %q, want 301 to /dav/", rec.Code, rec.Header().Get("Location"))
	}
	for _, target := range []string{"/.well-known/caldav/", "/.well-known/carddav/", "/.well-known/CalDAV"} {
		if rec := serveTarget(r, "PROPFIND", target, nil); rec.Code != http.StatusNotFound {
			t.Fatalf("PROPFIND %s = %d, want 404", target, rec.Code)
		}
	}
}
