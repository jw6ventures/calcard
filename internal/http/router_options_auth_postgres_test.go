package httpserver

import (
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// OPTIONS stays open for anonymous discovery, but one carrying credentials is
// authenticated as every other DAV method is, so the Allow it advertises for
// an existing address book is the one the 405 for MKCOL there carries, and a
// wrong password draws the same challenge.
func TestPostgres_CredentialedOptionsAdvertisesWhatTheRouterServes(t *testing.T) {
	database := store.New(pgtest.Open(t, "calcard_http_test", pgtest.RepoPath(t, "db.sql"), 5))
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "options-owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Contacts"})
	if err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{BaseURL: "https://localhost:8443"}
	authService := newTestAuthService(t, cfg, database)
	password, _, err := authService.CreateAppPassword(ctx, user.ID, "client", nil)
	if err != nil {
		t.Fatal(err)
	}
	r := NewRouter(cfg, database, authService)
	target := fmt.Sprintf("/dav/addressbooks/%d/", book.ID)
	serve := func(method, username, password string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, target, nil)
		req.TLS = &tls.ConnectionState{}
		if username != "" {
			req.SetBasicAuth(username, password)
		}
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}

	mkcol := serve("MKCOL", user.PrimaryEmail, password)
	if mkcol.Code != http.StatusMethodNotAllowed {
		t.Fatalf("MKCOL %s = %d, want 405: %s", target, mkcol.Code, mkcol.Body.String())
	}
	options := serve(http.MethodOptions, user.PrimaryEmail, password)
	if options.Code != http.StatusNoContent {
		t.Fatalf("credentialed OPTIONS %s = %d, want 204: %s", target, options.Code, options.Body.String())
	}
	if got, want := options.Header().Get("Allow"), mkcol.Header().Get("Allow"); got != want {
		t.Fatalf("OPTIONS Allow = %q, MKCOL 405 Allow = %q", got, want)
	}

	if anonymous := serve(http.MethodOptions, "", ""); anonymous.Code != http.StatusNoContent || anonymous.Header().Get("Allow") == "" {
		t.Fatalf("anonymous OPTIONS %s = %d Allow=%q, want 204 with Allow", target, anonymous.Code, anonymous.Header().Get("Allow"))
	}

	refused := serve("PROPFIND", user.PrimaryEmail, "wrong-password")
	if refused.Code != http.StatusUnauthorized {
		t.Fatalf("PROPFIND with a wrong password = %d, want 401", refused.Code)
	}
	badOptions := serve(http.MethodOptions, user.PrimaryEmail, "wrong-password")
	if badOptions.Code != refused.Code || badOptions.Header().Get("WWW-Authenticate") != refused.Header().Get("WWW-Authenticate") {
		t.Fatalf("OPTIONS with a wrong password = %d %q, want %d %q as PROPFIND gets",
			badOptions.Code, badOptions.Header().Get("WWW-Authenticate"), refused.Code, refused.Header().Get("WWW-Authenticate"))
	}
}
