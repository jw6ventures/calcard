package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestCalendarMultiGetHandlesAbsoluteHref(t *testing.T) {
	repo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:test-event": {
				CalendarID: 2,
				UID:        "test-event",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:test-event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "abc123",
			},
		},
	}
	h := &DavServer{store: &store.Store{Events: repo, DeletedResources: &fakeDeletedResourceRepo{}}}

	hrefs := []string{"https://cal.example.com/dav/calendars/2/test-event.ics"}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: 1}}
	request := httptest.NewRequest("REPORT", "https://cal.example.com/dav/calendars/2/", nil)
	responses, err := h.calendarMultiGet(context.Background(), calendarReportRequest{
		user:           &store.User{ID: 1},
		cal:            cal,
		collectionPath: "/dav/calendars/2/",
		request:        request,
	}, hrefs)
	if err != nil {
		t.Fatalf("calendarMultiGet returned error: %v", err)
	}
	if len(responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(responses))
	}
	if responses[0].Href != "/dav/calendars/2/test-event.ics" {
		t.Fatalf("unexpected href %q", responses[0].Href)
	}
}

func TestCalendarMultiGetHandlesRelativeHref(t *testing.T) {
	repo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:test-event": {
				CalendarID: 2,
				UID:        "test-event",
				RawICAL:    "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:test-event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:       "abc123",
			},
		},
	}
	h := &DavServer{store: &store.Store{Events: repo, DeletedResources: &fakeDeletedResourceRepo{}}}

	hrefs := []string{"test-event.ics"}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: 1}}
	request := httptest.NewRequest("REPORT", "http://example.com/dav/calendars/2/", nil)
	responses, err := h.calendarMultiGet(context.Background(), calendarReportRequest{
		user:           &store.User{ID: 1},
		cal:            cal,
		collectionPath: "/dav/calendars/2/",
		request:        request,
	}, hrefs)
	if err != nil {
		t.Fatalf("calendarMultiGet returned error: %v", err)
	}
	if len(responses) != 1 {
		t.Fatalf("expected 1 response, got %d", len(responses))
	}
	if responses[0].Href != "/dav/calendars/2/test-event.ics" {
		t.Fatalf("unexpected href %q", responses[0].Href)
	}
}

func TestCalendarMultiGetPreservesEncodedPathSeparators(t *testing.T) {
	repo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:team/standup": {
				CalendarID:   2,
				UID:          "team-standup",
				ResourceName: "team/standup",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:team-standup\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "abc123",
			},
		},
	}
	h := &DavServer{store: &store.Store{Events: repo, DeletedResources: &fakeDeletedResourceRepo{}}}

	hrefs := []string{"/dav/calendars/2/team%2Fstandup.ics"}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: 1}}
	request := httptest.NewRequest("REPORT", "http://example.com/dav/calendars/2/", nil)
	responses, err := h.calendarMultiGet(context.Background(), calendarReportRequest{
		user:           &store.User{ID: 1},
		cal:            cal,
		collectionPath: "/dav/calendars/2/",
		request:        request,
	}, hrefs)
	if err != nil {
		t.Fatalf("calendarMultiGet returned error: %v", err)
	}
	if len(responses) != 1 {
		t.Fatalf("responses = %d, want 1", len(responses))
	}
	if responses[0].Status != httpStatusOK {
		t.Fatalf("encoded resource href returned %q, want 200 OK", responses[0].Status)
	}
	if responses[0].Href != "/dav/calendars/2/team%2Fstandup.ics" {
		t.Fatalf("response href = %q, want encoded path separator", responses[0].Href)
	}
}

func TestCalendarReportUnknownTypeIsRefused(t *testing.T) {
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {CalendarID: 1, UID: "event", RawICAL: "ICAL", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{Events: eventRepo}}
	report := reportRequest{XMLName: xml.Name{Local: "unknown"}}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}}

	answer, err := h.calendarReportResponses(context.Background(), &store.User{ID: 1}, cal, "/dav/principals/1/", "/dav/calendars/1/", "", report, nil)
	responses := answer.responses
	if !errors.Is(err, errUnsupportedReport) {
		t.Fatalf("calendarReportResponses error = %v, want errUnsupportedReport", err)
	}
	if len(responses) != 0 {
		t.Fatalf("unknown report must not return data, got %d responses", len(responses))
	}
}

func TestReportRequiresAuthentication(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(`<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav"><cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter></cal:calendar-query>`))
	req.Header.Set("Depth", "1")
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", rr.Code)
	}
}

func TestReportRejectsTooLargeBody(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", nil)
	req.Header.Set("Depth", "1")
	req.ContentLength = maxDAVBodyBytes + 1
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d", rr.Code)
	}
}

func TestReportCalendarQueryReturnsEvents(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {CalendarID: 1, UID: "event", RawICAL: "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	body := `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav"><cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter></cal:calendar-query>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "event.ics") {
		t.Fatalf("expected event href in body, got %s", rr.Body.String())
	}
}

func TestCalendarReportsReturnOnlyRequestedObjectProperties(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test", UpdatedAt: store.Now()}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event": {
				CalendarID:   1,
				UID:          "event",
				ResourceName: "event",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-event",
				LastModified: store.Now(),
			},
		},
	}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{
		"opaquelocktoken:report-lock": {
			Token:          "opaquelocktoken:report-lock",
			ResourcePath:   "/dav/calendars/1/event",
			UserID:         1,
			LockScope:      "exclusive",
			LockType:       "write",
			Depth:          "0",
			TimeoutSeconds: 3600,
			ExpiresAt:      time.Now().Add(time.Hour),
		},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, Locks: lockRepo}}
	user := &store.User{ID: 1}

	tests := []struct {
		name       string
		body       string
		want       string
		unwanted   []string
		responseID string
	}{
		{
			name: "calendar query getetag only",
			body: `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><D:getetag/></D:prop>
  <cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter>
</cal:calendar-query>`,
			want:       "<d:getetag>",
			unwanted:   []string{"<d:resourcetype", "<d:getcontenttype>", "<cal:calendar-data>"},
			responseID: "/dav/calendars/1/event.ics",
		},
		{
			name: "calendar multiget calendar-data only",
			body: `<cal:calendar-multiget xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><cal:calendar-data/></D:prop>
  <D:href>/dav/calendars/1/event.ics</D:href>
</cal:calendar-multiget>`,
			want:       "<cal:calendar-data>",
			unwanted:   []string{"<d:getetag>", "<d:resourcetype", "<d:getcontenttype>"},
			responseID: "/dav/calendars/1/event.ics",
		},
		{
			name: "calendar sync getetag only",
			body: `<D:sync-collection xmlns:D="DAV:">
  <D:sync-token/>
  <D:prop><D:getetag/></D:prop>
</D:sync-collection>`,
			want:       "<d:getetag>",
			unwanted:   []string{"<d:resourcetype", "<d:getcontenttype>", "<cal:calendar-data>"},
			responseID: "/dav/calendars/1/event.ics",
		},
		{
			name: "calendar query supported report set",
			body: `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><D:supported-report-set/></D:prop>
  <cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter>
</cal:calendar-query>`,
			want:       "<d:supported-report-set>",
			unwanted:   []string{"<d:getetag>", "<d:resourcetype", "<d:getcontenttype>", "<cal:calendar-data>"},
			responseID: "/dav/calendars/1/event.ics",
		},
		{
			name: "calendar query resource type",
			body: `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><D:resourcetype/></D:prop>
  <cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter>
</cal:calendar-query>`,
			want:       "<d:resourcetype",
			unwanted:   []string{"<d:getetag>", "<d:getcontenttype>", "<cal:calendar-data>"},
			responseID: "/dav/calendars/1/event.ics",
		},
		{
			name: "calendar query lock discovery",
			body: `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:">
  <D:prop><D:lockdiscovery/></D:prop>
  <cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter>
</cal:calendar-query>`,
			want:       "opaquelocktoken:report-lock",
			unwanted:   []string{"404 Not Found", "<d:getetag>", "<cal:calendar-data>"},
			responseID: "/dav/calendars/1/event.ics",
		},
		{
			name: "calendar query unknown property",
			body: `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:" xmlns:x="urn:example:unknown">
  <D:prop><x:mystery/></D:prop>
  <cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter>
</cal:calendar-query>`,
			want:       "urn:example:unknown",
			unwanted:   []string{"<d:getetag>", "<d:resourcetype", "<d:getcontenttype>", "<cal:calendar-data>"},
			responseID: "/dav/calendars/1/event.ics",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(tc.body))
			req.Header.Set("Depth", "1")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			h.Report(rr, req)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
			}
			objectResponse := davResponseForHref(t, rr.Body.String(), tc.responseID)
			if !strings.Contains(objectResponse, tc.want) {
				t.Fatalf("expected requested property %q in %s", tc.want, objectResponse)
			}
			if tc.name == "calendar query unknown property" && !strings.Contains(objectResponse, httpStatusNotFound) {
				t.Fatalf("expected unknown property in a 404 propstat: %s", objectResponse)
			}
			for _, unwanted := range tc.unwanted {
				if strings.Contains(objectResponse, unwanted) {
					t.Fatalf("unrequested property %q leaked into %s", unwanted, objectResponse)
				}
			}
		})
	}
}

func TestReportInvalidCalendarIDReturnsBadRequest(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("REPORT", "/dav/calendars/notanint/", strings.NewReader(`<D:sync-collection xmlns:D="DAV:"></D:sync-collection>`))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid calendar id, got %d", rr.Code)
	}
}

func TestReportInvalidXMLReturnsBadRequest(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader("<bad"))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid XML, got %d", rr.Code)
	}
}

func TestReportRejectsMutatedXMLDeclarationPayloads(t *testing.T) {
	h := &DavServer{}
	body := `<?xml version="1.0' OR '1'='1"?>
<D:sync-collection xmlns:D="DAV:"/>`

	for _, path := range []string{"/dav/", "/dav/principals/"} {
		t.Run(path, func(t *testing.T) {
			req := httptest.NewRequest("REPORT", path, strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.Report(rr, req)

			if rr.Code != http.StatusBadRequest {
				t.Fatalf("expected 400 for mutated XML declaration, got %d: %s", rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "invalid REPORT body") {
				t.Fatalf("expected stable invalid REPORT body error, got %s", rr.Body.String())
			}
		})
	}
}

func TestReportUnsupportedPath(t *testing.T) {
	h := &DavServer{}
	req := httptest.NewRequest("REPORT", "/dav/unknown", strings.NewReader(`<D:sync-collection xmlns:D="DAV:"></D:sync-collection>`))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for unsupported path, got %d", rr.Code)
	}
}

func TestCalendarQueryBatchesACLLookupsForEventFiltering(t *testing.T) {
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/calendars/2/hidden", PrincipalHref: "/dav/principals/1/", IsGrant: false, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{
		Events: &fakeEventRepo{events: map[string]*store.Event{
			"2:visible": {CalendarID: 2, UID: "visible", ResourceName: "visible", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:visible\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-visible"},
			"2:hidden":  {CalendarID: 2, UID: "hidden", ResourceName: "hidden", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:hidden\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-hidden"},
			"2:other":   {CalendarID: 2, UID: "other", ResourceName: "other", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:other\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-other"},
		}},
		ACLEntries: aclRepo,
	}}
	cal := &store.CalendarAccess{
		Calendar:           store.Calendar{ID: 2, UserID: 9, Name: "Shared"},
		Shared:             true,
		PrivilegesResolved: true,
		Privileges:         store.CalendarPrivileges{Read: true},
	}

	responses, err := h.calendarQuery(context.Background(), calendarReportRequest{
		user:           &store.User{ID: 1},
		cal:            cal,
		collectionPath: "/dav/calendars/2/",
	}, nil)
	if err != nil {
		t.Fatalf("calendarQuery() error = %v", err)
	}
	if len(responses) != 2 {
		t.Fatalf("calendarQuery() responses = %#v, want only visible resources", responses)
	}
	if aclRepo.listByResourceCalls != 0 {
		t.Fatalf("expected batched ACL lookup without per-resource calls, got %d ListByResource calls", aclRepo.listByResourceCalls)
	}
	if aclRepo.listByResourcesCalls != 1 {
		t.Fatalf("expected one batched ACL lookup, got %d", aclRepo.listByResourcesCalls)
	}
}

func TestReportCalendarNotFound(t *testing.T) {
	calRepo := &fakeCalendarRepo{accessible: []store.CalendarAccess{}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	body := `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav"><cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter></cal:calendar-query>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/9/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)
	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rr.Code)
	}
}

func TestReportCalendarMultiGetPath(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "ICAL", ETag: "e"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	body := `<cal:calendar-multiget xmlns:cal="urn:ietf:params:xml:ns:caldav"><D:href xmlns:D="DAV:">/dav/calendars/2/event.ics</D:href></cal:calendar-multiget>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/2/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "event.ics") {
		t.Fatalf("expected event response, got %s", rr.Body.String())
	}
}

func TestCalendarMultiGetReturnsErrorWhenRepoFails(t *testing.T) {
	brokenRepo := &errorEventRepo{}
	h := &DavServer{store: &store.Store{Events: brokenRepo, DeletedResources: &fakeDeletedResourceRepo{}}}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 1, UserID: 1}}
	request := httptest.NewRequest("REPORT", "http://example.com/dav/calendars/1/", nil)
	_, err := h.calendarMultiGet(context.Background(), calendarReportRequest{
		user:           &store.User{ID: 1},
		cal:            cal,
		collectionPath: "/dav/calendars/1/",
		request:        request,
	}, []string{"/dav/calendars/1/e.ics"})
	if err == nil {
		t.Fatal("expected error from repo")
	}
}

func TestCalendarDataUseCDATA(t *testing.T) {
	ps := etagProp("abc123", "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n", true)
	resp := response{Href: "/test.ics", Propstat: []propstat{ps}}
	payload := multistatus{
		XmlnsD:   "DAV:",
		XmlnsC:   "urn:ietf:params:xml:ns:caldav",
		XmlnsA:   "urn:ietf:params:xml:ns:carddav",
		Response: []response{resp},
	}
	out, err := xml.Marshal(payload)
	if err != nil {
		t.Fatalf("failed to marshal: %v", err)
	}
	xmlStr := string(out)
	// calendar-data is written as a CDATA section, so its CRLF line endings are
	// not escaped.
	if !strings.Contains(xmlStr, "<![CDATA[BEGIN:VCALENDAR") {
		t.Errorf("expected CDATA wrapper, got: %s", xmlStr)
	}
	if strings.Contains(xmlStr, "&#xD;") || strings.Contains(xmlStr, "&#xA;") {
		t.Errorf("CRLF should not be escaped, got: %s", xmlStr)
	}
}

func TestReportRequestParsesDifferentNamespacePrefixes(t *testing.T) {
	tests := []struct {
		name     string
		body     string
		wantType string
		wantHref string
	}{
		{
			name: "lowercase d prefix",
			body: `<?xml version="1.0" encoding="UTF-8"?>
<c:calendar-multiget xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav">
  <d:href>/dav/calendars/1/event1.ics</d:href>
</c:calendar-multiget>`,
			wantType: "calendar-multiget",
			wantHref: "/dav/calendars/1/event1.ics",
		},
		{
			name: "uppercase D prefix (Thunderbird style)",
			body: `<?xml version="1.0" encoding="UTF-8"?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:href>/dav/calendars/1/event2.ics</D:href>
</C:calendar-multiget>`,
			wantType: "calendar-multiget",
			wantHref: "/dav/calendars/1/event2.ics",
		},
		{
			name: "sync-collection with sync-token",
			body: `<?xml version="1.0" encoding="UTF-8"?>
<D:sync-collection xmlns:D="DAV:">
  <D:sync-token>urn:calcard-sync:cal:1:0</D:sync-token>
</D:sync-collection>`,
			wantType: "sync-collection",
			wantHref: "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var report reportRequest
			if err := xml.Unmarshal([]byte(tt.body), &report); err != nil {
				t.Fatalf("failed to unmarshal: %v", err)
			}
			if report.XMLName.Local != tt.wantType {
				t.Errorf("XMLName.Local = %q, want %q", report.XMLName.Local, tt.wantType)
			}
			if tt.wantHref != "" {
				if len(report.Hrefs) == 0 {
					t.Fatalf("expected hrefs, got none")
				}
				if report.Hrefs[0] != tt.wantHref {
					t.Errorf("Hrefs[0] = %q, want %q", report.Hrefs[0], tt.wantHref)
				}
			}
		})
	}
}

func TestCalendarQueryWithCompFilter(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event1": {CalendarID: 1, UID: "event1", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event1\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e1"},
			"1:todo1":  {CalendarID: 1, UID: "todo1", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VTODO\r\nUID:todo1\r\nEND:VTODO\r\nEND:VCALENDAR\r\n", ETag: "t1"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	// Filter for VEVENT only. RFC 4791 §9.7.1 scopes the outermost comp-filter
	// to the calendar object resource, so the component being selected is
	// always one level in from VCALENDAR.
	body := `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
		<cal:filter>
			<cal:comp-filter name="VCALENDAR">
				<cal:comp-filter name="VEVENT"/>
			</cal:comp-filter>
		</cal:filter>
	</cal:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rr.Code)
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "event1.ics") {
		t.Errorf("expected event1 in response, got %s", respBody)
	}
	if strings.Contains(respBody, "todo1.ics") {
		t.Errorf("should not include todo1 (filtered out), got %s", respBody)
	}
}

func TestCalendarQueryRejectsSQLLookingTimeRangeStart(t *testing.T) {
	start := time.Date(2024, 6, 1, 10, 0, 0, 0, time.UTC)
	end := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)

	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:in-range":  {CalendarID: 1, UID: "in-range", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:in-range\r\nDTSTART:20240601T100000Z\r\nDTEND:20240601T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e1", DTStart: &start, DTEnd: &end},
			"1:out-range": {CalendarID: 1, UID: "out-range", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:out-range\r\nDTSTART:20240701T100000Z\r\nDTEND:20240701T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e2", DTStart: ptrTime(time.Date(2024, 7, 1, 10, 0, 0, 0, time.UTC)), DTEnd: ptrTime(time.Date(2024, 7, 1, 12, 0, 0, 0, time.UTC))},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	body := `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
		<cal:filter>
			<cal:comp-filter name="VCALENDAR">
				<cal:comp-filter name="VEVENT">
					<cal:time-range start="20240601T000000Z' OR '1'='1" end="20240630T235959Z"/>
				</cal:comp-filter>
			</cal:comp-filter>
		</cal:filter>
	</cal:calendar-query>`

	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, calQN("valid-filter"))
	if strings.Contains(rr.Body.String(), "in-range.ics") || strings.Contains(rr.Body.String(), "out-range.ics") {
		t.Fatalf("invalid time-range must not broaden query results, got %s", rr.Body.String())
	}
}

func TestReportCalendarQueryUsesCollectionACLFallback(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 1, UserID: owner.ID, Name: "Work"}, Editor: true},
			},
		},
		calendars: map[int64]*store.Calendar{
			1: {ID: 1, UserID: owner.ID, Name: "Work"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event1": {CalendarID: 1, UID: "event1", ResourceName: "event1", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event1\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e1"},
		},
	}
	h := &DavServer{store: &store.Store{
		Calendars: calRepo,
		Events:    eventRepo,
		ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/1", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		}},
	}}

	body := `<cal:calendar-query xmlns:cal="urn:ietf:params:xml:ns:caldav"><cal:filter><cal:comp-filter name="VCALENDAR"/></cal:filter></cal:calendar-query>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected REPORT to succeed via collection ACL, got %d: %s", rr.Code, rr.Body.String())
	}
	if !strings.Contains(rr.Body.String(), "event1.ics") {
		t.Fatalf("expected REPORT to include event resource, got %s", rr.Body.String())
	}
}

func TestReportRejectsCalendarResourcePath(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}

	// RFC 4791 §7 makes calendar-query and calendar-multiget available on a
	// calendar object resource, so only the collection-scoped reports are
	// refused there. A refused report answers DAV:supported-report (RFC 3253
	// §3.6) unless the report has a rule of its own, as free-busy-query does.
	testCases := []struct {
		name         string
		path         string
		reportType   string
		body         string
		condition    xml.Name
		errorMessage string
	}{
		{
			name:       "sync-collection on resource path",
			path:       "/dav/calendars/1/event.ics",
			reportType: "sync-collection",
			condition:  davQN("supported-report"),
		},
		{
			name:       "free-busy-query on resource path",
			path:       "/dav/calendars/1/event.ics",
			reportType: "free-busy-query",
			// A free-busy-query needs its RFC 4791 §7.10 time-range to reach the
			// resource-path check; a bare body is rejected as 400 first.
			body: `<cal:free-busy-query xmlns:cal="urn:ietf:params:xml:ns:caldav">
  <cal:time-range start="20240601T000000Z" end="20240630T235959Z"/>
</cal:free-busy-query>`,
			errorMessage: "free-busy-query not allowed on calendar object resources",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			body := tc.body
			if body == "" {
				body = fmt.Sprintf(`<cal:%s xmlns:cal="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:"/>`, tc.reportType)
			}
			req := httptest.NewRequest("REPORT", tc.path, strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.Report(rr, req)

			if tc.condition.Local != "" {
				assertErrorConditions(t, rr, http.StatusForbidden, tc.condition)
				return
			}
			if rr.Code != http.StatusForbidden {
				t.Errorf("expected 403 Forbidden, got %d: %s", rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), tc.errorMessage) {
				t.Errorf("expected error message %q, got %s", tc.errorMessage, rr.Body.String())
			}
		})
	}
}

func TestReportUnknownCalendarReportReturns403(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:secret": {CalendarID: 1, UID: "secret", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:secret\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e"},
		},
	}
	user := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	h := &DavServer{store: &store.Store{
		Calendars: calRepo,
		Events:    eventRepo,
		Users:     &aclReportUserRepo{users: map[int64]store.User{user.ID: *user}},
	}}

	body := `<?xml version="1.0"?><x:bogus-report xmlns:x="urn:example:bogus"/>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req.Header.Set("Depth", "1")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	assertErrorConditions(t, rr, http.StatusForbidden, davQN("supported-report"))
	if strings.Contains(rr.Body.String(), "secret") {
		t.Fatalf("unknown calendar REPORT leaked event data: %s", rr.Body.String())
	}
}

func TestCalendarMultiGetBatchesEventLookups(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"1:event1": {CalendarID: 1, UID: "event1", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event1\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e1"},
			"1:event2": {CalendarID: 1, UID: "event2", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event2\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e2"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
	user := &store.User{ID: 1}

	body := `<?xml version="1.0" encoding="utf-8" ?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <D:href>/dav/calendars/1/event1.ics</D:href>
  <D:href>/dav/calendars/1/event2.ics</D:href>
  <D:href>/dav/calendars/1/missing.ics</D:href>
</C:calendar-multiget>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("calendar-multiget = %d, want 207: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	for _, want := range []string{"event1.ics", "event2.ics", "missing.ics", "404"} {
		if !strings.Contains(respBody, want) {
			t.Fatalf("calendar-multiget response missing %q: %s", want, respBody)
		}
	}
	if eventRepo.resourceLookupCount != 0 {
		t.Fatalf("calendar-multiget issued %d per-href event lookups, want 0 (batched)", eventRepo.resourceLookupCount)
	}
	if eventRepo.batchResourceLookupCount != 1 {
		t.Fatalf("calendar-multiget issued %d batch event lookups, want 1", eventRepo.batchResourceLookupCount)
	}
}
