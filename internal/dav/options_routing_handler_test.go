package dav

import (
	"encoding/xml"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestOptionsAdvertisesDAVCapabilities(t *testing.T) {
	h := &DavServer{}
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodOptions, "/dav", nil)

	h.ServeHTTP(rr, req)

	res := rr.Result()
	if res.StatusCode != http.StatusNoContent {
		t.Fatalf("unexpected status %d", res.StatusCode)
	}
	if allow := res.Header.Get("Allow"); !strings.Contains(allow, "PROPFIND") || !strings.Contains(allow, "REPORT") {
		t.Fatalf("Allow header missing DAV verbs: %q", allow)
	}
	if dav := res.Header.Get("DAV"); dav != "1, 2, 3, access-control, calendar-access, addressbook" {
		t.Fatalf("DAV header = %q", dav)
	}
	if patch := res.Header.Get("Accept-Patch"); patch != "" {
		t.Fatalf("Accept-Patch must not be advertised while PATCH is unimplemented, got %q", patch)
	}
}

func TestOptionsAdvertisesCopyMoveForSupportedResources(t *testing.T) {
	h := &DavServer{}

	tests := []struct {
		path          string
		wantCopyMove  bool
		wantDAVHeader string
	}{
		{path: "/dav/addressbooks/5/", wantCopyMove: false, wantDAVHeader: "1, 2, 3, access-control, calendar-access, addressbook, extended-mkcol"},
		{path: "/dav/addressbooks/5/alice.vcf", wantCopyMove: true, wantDAVHeader: "1, 2, 3, access-control, calendar-access, addressbook, extended-mkcol"},
		{path: "/dav/calendars/2/", wantCopyMove: true, wantDAVHeader: "1, 2, 3, access-control, calendar-access, addressbook, extended-mkcol"},
		{path: "/dav/calendars/2/event.ics", wantCopyMove: true, wantDAVHeader: "1, 2, 3, access-control, calendar-access, addressbook, extended-mkcol"},
	}

	for _, tc := range tests {
		t.Run(tc.path, func(t *testing.T) {
			rr := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodOptions, tc.path, nil)

			h.ServeHTTP(rr, req)

			allow := rr.Result().Header.Get("Allow")
			hasCopy := strings.Contains(allow, "COPY")
			hasMove := strings.Contains(allow, "MOVE")
			if hasCopy != tc.wantCopyMove || hasMove != tc.wantCopyMove {
				t.Fatalf("Allow header for %s = %q, want COPY/MOVE present=%t", tc.path, allow, tc.wantCopyMove)
			}
			if got := rr.Result().Header.Get("DAV"); got != tc.wantDAVHeader {
				t.Fatalf("DAV header for %s = %q, want %q", tc.path, got, tc.wantDAVHeader)
			}
		})
	}
}

func TestGetRootIsNotAllowed(t *testing.T) {
	// GET has no defined body for collections; capability discovery belongs
	// to OPTIONS. A 200 with an empty body confuses client probes, so GET is
	// refused 405 and Allow leaves it out.
	h := &DavServer{}
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/dav", nil)
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rr.Code)
	}
}

func TestSupportsCopyMove(t *testing.T) {
	tests := []struct {
		path string
		want bool
	}{
		{path: "", want: false},
		{path: "/", want: false},
		{path: "/dav", want: false},
		{path: "/dav/addressbooks/5/", want: false},
		{path: "/dav/addressbooks/5/alice.vcf", want: true},
		{path: "/dav/calendars/2/", want: true},
		{path: "/dav/calendars/2/event.ics", want: true},
	}

	for _, tc := range tests {
		if got := supportsCopyMove(tc.path); got != tc.want {
			t.Fatalf("supportsCopyMove(%q) = %t, want %t", tc.path, got, tc.want)
		}
	}
}

func TestNewServerInitializesFields(t *testing.T) {
	cfg := &config.Config{}
	s := &store.Store{}
	h := NewDavServer(Options{Config: cfg, Store: s})
	if h.cfg != cfg || h.store != s {
		t.Fatal("server fields not initialized")
	}
}

func TestGetUnknownDavPathReturns404(t *testing.T) {
	h := &DavServer{store: &store.Store{}}
	user := &store.User{ID: 1}

	req := httptest.NewRequest(http.MethodGet, "/dav/unknown-collection", nil)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("GET on unknown /dav path = %d, want 404: %s", rr.Code, rr.Body.String())
	}
}

// RFC 3253 §3.1.5 makes DAV:supported-report-set the set of reports a resource
// supports, so every report named there must answer one. The advertised set on
// a calendar collection spans three specifications — the CalDAV reports, RFC
// 6578 §3.2 sync-collection and RFC 3253 §3.8 expand-property — which is why
// this test lives here rather than in the RFC 4791 suite: exercising it means
// executing reports RFC 4791 does not define.
func TestSupportedReportSetAdvertisedReportsActuallyWork(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: store.Now()}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {
				CalendarID: 1,
				UID:        "event",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "e",
				DTStart:    &start,
				DTEnd:      &end,
			},
		},
	}
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	h := &DavServer{store: &store.Store{
		Calendars: calRepo,
		Events:    eventRepo,
		Users:     &aclReportUserRepo{users: map[int64]store.User{user.ID: *user}},
	}}

	// Each advertised report is paired with a minimal well-formed body and the
	// status a working implementation returns. A report that gains an
	// advertisement without gaining an entry here fails the exactness check
	// below rather than going silently unexercised.
	type reportCase struct {
		body       string
		wantStatus int
	}
	cases := map[xml.Name]reportCase{
		calQN("calendar-query"): {
			body: `<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` +
				`<D:prop><D:getetag/></D:prop><C:filter><C:comp-filter name="VCALENDAR">` +
				`<C:comp-filter name="VEVENT"/></C:comp-filter></C:filter></C:calendar-query>`,
			wantStatus: http.StatusMultiStatus,
		},
		calQN("calendar-multiget"): {
			body: `<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` +
				`<D:prop><D:getetag/></D:prop><D:href>/dav/calendars/1/event.ics</D:href></C:calendar-multiget>`,
			wantStatus: http.StatusMultiStatus,
		},
		calQN("free-busy-query"): {
			body: `<C:free-busy-query xmlns:C="urn:ietf:params:xml:ns:caldav">` +
				`<C:time-range start="20240601T000000Z" end="20240630T235959Z"/></C:free-busy-query>`,
			wantStatus: http.StatusOK,
		},
		davQN("sync-collection"): {
			body: `<D:sync-collection xmlns:D="DAV:"><D:sync-token/>` +
				`<D:sync-level>1</D:sync-level><D:prop><D:getetag/></D:prop></D:sync-collection>`,
			wantStatus: http.StatusMultiStatus,
		},
		davQN("expand-property"): {
			body:       `<D:expand-property xmlns:D="DAV:"><D:property name="owner"/></D:expand-property>`,
			wantStatus: http.StatusMultiStatus,
		},
		davQN("acl-principal-prop-set"): {
			body:       `<D:acl-principal-prop-set xmlns:D="DAV:"><D:prop><D:displayname/></D:prop></D:acl-principal-prop-set>`,
			wantStatus: http.StatusMultiStatus,
		},
		davQN("principal-match"): {
			body:       `<D:principal-match xmlns:D="DAV:"><D:self/><D:prop><D:displayname/></D:prop></D:principal-match>`,
			wantStatus: http.StatusMultiStatus,
		},
		davQN("principal-property-search"): {
			body: `<D:principal-property-search xmlns:D="DAV:"><D:property-search>` +
				`<D:prop><D:displayname/></D:prop><D:match>owner</D:match></D:property-search>` +
				`<D:apply-to-principal-collection-set/></D:principal-property-search>`,
			wantStatus: http.StatusMultiStatus,
		},
	}

	req := httptest.NewRequest("PROPFIND", "/dav/calendars/1/", nil)
	req.Header.Set("Depth", "0")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	ms := decodeMultistatus(t, rr)
	advertised := ms.responseForHref(t, "/dav/calendars/1/").supportedReports(t)

	known := make([]xml.Name, 0, len(cases))
	for name := range cases {
		known = append(known, name)
	}
	if qnList(advertised) != qnList(known) {
		t.Fatalf("supported-report-set advertises %s, but this test can exercise %s", qnList(advertised), qnList(known))
	}

	for _, name := range advertised {
		t.Run(name.Local, func(t *testing.T) {
			tc := cases[name]
			req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(tc.body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)

			if rr.Code != tc.wantStatus {
				t.Errorf("%s is advertised in supported-report-set but returned %d, want %d; body: %s",
					qnString(name), rr.Code, tc.wantStatus, rr.Body.String())
			}
		})
	}
}
