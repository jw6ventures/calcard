package dav

import (
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/textproto"
	"strconv"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
)

// An informational response such as 103 Early Hints (RFC 8297) precedes the
// final one, so a handler that sends it is still reading: its snapshot stays
// open, and ends at the final response.
func TestPostgres_EarlyHintsKeepTheReadSnapshotOpen(t *testing.T) {
	f := newSnapshotLifetimeFixture(t)
	calendarID, err := strconv.ParseInt(strings.Trim(strings.TrimPrefix(f.calendar, "/dav/calendars/"), "/"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	// The handler runs on the server's goroutine, so its reads' errors come
	// back over a channel rather than through shared variables.
	results := make(chan [2]error, 1)
	h := NewDavServer(Options{
		Store: f.database,
		Extensions: []Extension{extensionFunc(func(reg *Registry) {
			reg.RegisterCollection("/dav/hints")
			reg.RegisterMethod(http.MethodGet, "/dav/hints", MethodOptions{Auth: MethodAuthRequired}, func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Link", "</style.css>; rel=preload; as=style")
				w.WriteHeader(http.StatusEarlyHints)
				_, afterHints := f.database.Calendars.GetByID(r.Context(), calendarID)
				w.WriteHeader(http.StatusOK)
				_, afterFinal := f.database.Calendars.GetByID(r.Context(), calendarID)
				results <- [2]error{afterHints, afterFinal}
			})
		})},
	})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.ServeHTTP(w, r.WithContext(auth.WithUser(r.Context(), f.user)))
	}))
	defer srv.Close()

	var hints []int
	trace := &httptrace.ClientTrace{Got1xxResponse: func(code int, _ textproto.MIMEHeader) error {
		hints = append(hints, code)
		return nil
	}}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(t.Context(), trace), http.MethodGet, srv.URL+"/dav/hints/resource", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(hints) != 1 || hints[0] != http.StatusEarlyHints {
		t.Fatalf("GET = %d after informational %v, want 200 after one 103", resp.StatusCode, hints)
	}
	var got [2]error
	select {
	case got = <-results:
	case <-t.Context().Done():
		t.Fatal("handler did not report its reads")
	}
	if got[0] != nil {
		t.Errorf("read after 103 Early Hints: %v, want the snapshot still open", got[0])
	}
	if got[1] == nil {
		t.Errorf("read after the final status succeeded, want the snapshot ended")
	}
}
