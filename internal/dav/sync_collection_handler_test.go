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

func TestCalendarReportSyncCollectionReturnsToken(t *testing.T) {
	now := store.Now()
	repo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:test-event": {
				CalendarID:   2,
				UID:          "test-event",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:test-event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "abc123",
				LastModified: now,
			},
		},
	}
	h := &DavServer{store: &store.Store{Events: repo, DeletedResources: &fakeDeletedResourceRepo{}}}

	report := reportRequest{XMLName: xml.Name{Local: "sync-collection"}}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Test", CTag: 1, UpdatedAt: now}, Editor: true}
	answer, err := h.calendarReportResponses(context.Background(), &store.User{ID: 1}, cal, "/dav/principals/1/", "/dav/calendars/2/", "", report, nil)
	responses, token := answer.responses, answer.syncToken
	if err != nil {
		t.Fatalf("calendarReportResponses returned error: %v", err)
	}
	if token == "" {
		t.Fatalf("expected sync token, got empty string")
	}
	if len(responses) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(responses))
	}
	if responses[0].Href != "/dav/calendars/2/" {
		t.Fatalf("expected collection response first, got %s", responses[0].Href)
	}
}

func TestCalendarSyncCollectionIncludesDeletedResources(t *testing.T) {
	now := store.Now()
	repo := &fakeEventRepo{
		events: map[string]*store.Event{},
	}
	deletedRepo := &fakeDeletedResourceRepo{
		deleted: []store.DeletedResource{
			{ID: 1, ResourceType: "event", CollectionID: 2, UID: "deleted-uid", ResourceName: "deleted-resource", DeletedAt: now},
		},
	}
	repo.tombstones = deletedRepo
	h := &DavServer{store: &store.Store{Events: repo, DeletedResources: deletedRepo}}

	report := reportRequest{
		XMLName:   xml.Name{Local: "sync-collection"},
		SyncToken: buildSyncToken("cal", 2, now.Add(-time.Hour)),
	}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Test", CTag: 2, UpdatedAt: now}, Editor: true}
	answer, err := h.calendarReportResponses(context.Background(), &store.User{ID: 1}, cal, "/dav/principals/1/", "/dav/calendars/2/", "", report, nil)
	responses := answer.responses
	if err != nil {
		t.Fatalf("calendarReportResponses returned error: %v", err)
	}
	// Should have collection response + deleted event
	if len(responses) != 2 {
		t.Fatalf("expected 2 responses, got %d", len(responses))
	}
	found := false
	for _, r := range responses {
		if strings.Contains(r.Href, "deleted-resource") {
			if r.Status != "HTTP/1.1 404 Not Found" {
				t.Errorf("expected 404 status for deleted event, got %q", r.Status)
			}
			found = true
		}
	}
	if !found {
		t.Error("deleted event response not found")
	}
}

func TestCalendarSyncCollectionRejectsInvalidToken(t *testing.T) {
	now := store.Now()
	repo := &fakeEventRepo{events: map[string]*store.Event{}}
	h := &DavServer{store: &store.Store{Events: repo, DeletedResources: &fakeDeletedResourceRepo{}}}
	report := reportRequest{
		XMLName:   xml.Name{Local: "sync-collection"},
		SyncToken: buildSyncToken("card", 2, now), // wrong kind for calendar
	}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Test", CTag: 2, UpdatedAt: now}, Editor: true}
	_, err := h.calendarReportResponses(context.Background(), &store.User{ID: 1}, cal, "/dav/principals/1/", "/dav/calendars/2/", "", report, nil)
	if !errors.Is(err, errInvalidSyncToken) {
		t.Fatalf("expected errInvalidSyncToken, got %v", err)
	}
}

func TestParseSyncTokenRoundTrip(t *testing.T) {
	ts := time.Date(2024, 6, 1, 12, 0, 0, 123, time.UTC)
	token := buildSyncToken("cal", 7, ts)
	info, err := parseSyncToken(token)
	if err != nil {
		t.Fatalf("parseSyncToken returned error: %v", err)
	}
	if info.Kind != "cal" || info.ID != 7 {
		t.Fatalf("unexpected info: %+v", info)
	}
	if !info.Timestamp.Equal(ts) {
		t.Fatalf("timestamp mismatch, got %v want %v", info.Timestamp, ts)
	}
}

func TestParseSyncTokenRejectsGarbage(t *testing.T) {
	if _, err := parseSyncToken("not-a-token"); !errors.Is(err, errInvalidSyncToken) {
		t.Fatalf("expected errInvalidSyncToken, got %v", err)
	}
}

func TestAddressBookSyncReturnsOnlyRequestedObjectProperties(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: now},
	}}
	contactRepo := &fakeContactRepo{contacts: map[string]*store.Contact{
		"5:alice": {AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "etag-alice", LastModified: now},
	}}
	lockRepo := &fakeLockRepo{locks: map[string]*store.Lock{
		"opaquelocktoken:address-report-lock": {
			Token:          "opaquelocktoken:address-report-lock",
			ResourcePath:   "/dav/addressbooks/5/alice",
			UserID:         1,
			LockScope:      "exclusive",
			LockType:       "write",
			Depth:          "0",
			TimeoutSeconds: 3600,
			ExpiresAt:      time.Now().Add(time.Hour),
		},
	}}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, Locks: lockRepo}}
	tests := []struct {
		name     string
		property string
		want     []string
		unwanted []string
	}{
		{
			name:     "getetag only",
			property: "<D:getetag/>",
			want:     []string{"<d:getetag>"},
			unwanted: []string{"<d:resourcetype", "<d:getcontenttype>", "<card:address-data>"},
		},
		{
			name:     "supported report set",
			property: "<D:supported-report-set/>",
			want:     []string{"<d:supported-report-set>", "addressbook-query", "addressbook-multiget"},
			unwanted: []string{"<d:getetag>", "<d:resourcetype", "<d:getcontenttype>", "<card:address-data>"},
		},
		{
			name:     "resource type",
			property: "<D:resourcetype/>",
			want:     []string{"<d:resourcetype"},
			unwanted: []string{"<d:getetag>", "<d:getcontenttype>", "<card:address-data>"},
		},
		{
			name:     "lock discovery",
			property: "<D:lockdiscovery/>",
			want:     []string{"<d:lockdiscovery>", "opaquelocktoken:address-report-lock"},
			unwanted: []string{"404 Not Found", "<d:getetag>", "<card:address-data>"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := `<D:sync-collection xmlns:D="DAV:">
  <D:sync-token/>
  <D:prop>` + tc.property + `</D:prop>
</D:sync-collection>`
			req := httptest.NewRequest("REPORT", "/dav/addressbooks/5/", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.Report(rr, req)

			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
			}
			objectResponse := davResponseForHref(t, rr.Body.String(), "/dav/addressbooks/5/alice.vcf")
			for _, want := range tc.want {
				if !strings.Contains(objectResponse, want) {
					t.Fatalf("expected requested property content %q in %s", want, objectResponse)
				}
			}
			for _, unwanted := range tc.unwanted {
				if strings.Contains(objectResponse, unwanted) {
					t.Fatalf("unrequested property %q leaked into %s", unwanted, objectResponse)
				}
			}
		})
	}
}

func TestReportAddressBookRejectsInvalidSyncToken(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts", CTag: 1, UpdatedAt: now},
		},
	}
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: &fakeContactRepo{}, DeletedResources: &fakeDeletedResourceRepo{}}}
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/3/", strings.NewReader(`<D:sync-collection xmlns:D="DAV:"><D:sync-token>urn:calcard-sync:cal:3:0</D:sync-token></D:sync-collection>`))
	req.Header.Set("Content-Type", "application/xml")
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	// RFC 6578 §3.2 names this failure DAV:valid-sync-token, and RFC 4918 §16
	// returns a named condition as the child of a top-level DAV:error rather
	// than as a bare status.
	assertErrorConditions(t, rr, http.StatusForbidden, davQN("valid-sync-token"))
}

func TestAddressBookSyncCollectionIncludesDeleted(t *testing.T) {
	now := store.Now()
	contacts := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"5:alive": {AddressBookID: 5, UID: "alive", RawVCard: "VCARD", ETag: "e", LastModified: now},
		},
	}
	deleted := &fakeDeletedResourceRepo{
		deleted: []store.DeletedResource{
			{ResourceType: "contact", CollectionID: 5, UID: "gone", DeletedAt: now},
		},
	}
	contacts.tombstones = deleted
	h := &DavServer{store: &store.Store{Contacts: contacts, DeletedResources: deleted}}
	report := reportRequest{
		XMLName:   xml.Name{Local: "sync-collection"},
		SyncToken: buildSyncToken("card", 5, now.Add(-time.Hour)),
	}
	book := &store.AddressBook{ID: 5, UserID: 1, Name: "Book", CTag: 1, UpdatedAt: now}
	user := &store.User{ID: 1}
	answer, err := h.addressBookReportResponses(context.Background(), user, book, "/dav/principals/1/", "/dav/addressbooks/5/", report, httptest.NewRequest("REPORT", "/dav/addressbooks/5/", nil))
	responses, token := answer.responses, answer.syncToken
	if err != nil {
		t.Fatalf("addressBookReportResponses returned error: %v", err)
	}
	if token == "" {
		t.Fatal("expected non-empty sync token")
	}
	if len(responses) != 3 {
		t.Fatalf("expected 3 responses (collection, contact, deleted), got %d", len(responses))
	}
	var sawDeleted bool
	for _, r := range responses {
		if strings.Contains(r.Href, "gone") {
			if r.Status != "HTTP/1.1 404 Not Found" {
				t.Fatalf("expected deleted resource to have 404 status, got %q", r.Status)
			}
			sawDeleted = true
		}
	}
	if !sawDeleted {
		t.Fatal("expected deleted resource response")
	}
}

func TestCalendarSyncCollectionFiltersByModifiedSince(t *testing.T) {
	then := time.Now().Add(-time.Hour)
	now := time.Now()
	repo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:old": {CalendarID: 2, UID: "old", RawICAL: "OLD", ETag: "1", LastModified: then},
			"2:new": {CalendarID: 2, UID: "new", RawICAL: "NEW", ETag: "2", LastModified: now},
		},
	}
	h := &DavServer{store: &store.Store{Events: repo, DeletedResources: &fakeDeletedResourceRepo{}}}
	report := reportRequest{
		XMLName:   xml.Name{Local: "sync-collection"},
		SyncToken: buildSyncToken("cal", 2, then),
	}
	cal := &store.CalendarAccess{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Test", CTag: 2, UpdatedAt: now}, Editor: true}
	answer, err := h.calendarReportResponses(context.Background(), &store.User{ID: 1}, cal, "/dav/principals/1/", "/dav/calendars/2/", "", report, nil)
	responses := answer.responses
	if err != nil {
		t.Fatalf("calendarReportResponses returned error: %v", err)
	}
	body := fmt.Sprint(responses)
	if strings.Contains(body, "old") {
		t.Fatalf("expected old event to be excluded from incremental sync, got %v", body)
	}
	if !strings.Contains(body, "new") {
		t.Fatalf("expected new event included, got %v", body)
	}
}

func TestReportCalendarInvalidSyncToken(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Test"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}, DeletedResources: &fakeDeletedResourceRepo{}}}
	req := httptest.NewRequest("REPORT", "/dav/calendars/1/", strings.NewReader(`<D:sync-collection xmlns:D="DAV:"><D:sync-token>urn:calcard-sync:card:1:0</D:sync-token></D:sync-collection>`))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for invalid calendar sync token, got %d", rr.Code)
	}
}

func TestReportCalendarSyncCollectionViaHandler(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work", CTag: 1, UpdatedAt: now}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", RawICAL: "ICAL", ETag: "e", LastModified: now},
		},
	}
	deletedRepo := &fakeDeletedResourceRepo{
		deleted: []store.DeletedResource{
			{ResourceType: "event", CollectionID: 2, UID: "gone", DeletedAt: now},
		},
	}
	eventRepo.tombstones = deletedRepo
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, DeletedResources: deletedRepo}}
	body := `<D:sync-collection xmlns:D="DAV:"><D:sync-token>` + buildSyncToken("cal", 2, now.Add(-time.Hour)) + `</D:sync-token></D:sync-collection>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/2/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)

	// Decoding is the assertion: RFC 6578 §6.4 sequences DAV:multistatus as
	// (response*, responsedescription?, sync-token?), so a sync token serialized
	// ahead of the responses fails the content model rather than the href set.
	ms := decodeMultistatus(t, rr)
	ms.assertHrefs(t, "/dav/calendars/2/", "/dav/calendars/2/event.ics", "/dav/calendars/2/gone.ics")
	if ms.SyncToken == "" {
		t.Errorf("sync-collection response carries no DAV:sync-token; body: %s", rr.Body.String())
	}
	if got := ms.responseForHref(t, "/dav/calendars/2/gone.ics").Status; statusCodeFromLine(t, got) != http.StatusNotFound {
		t.Errorf("tombstone status = %q, want 404", got)
	}
}

func TestReportCalendarSyncCollectionReturnsTombstoneForACLHiddenEvent(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: 9, Name: "Shared", CTag: 4, UpdatedAt: now},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:hidden": {
				CalendarID:   2,
				UID:          "hidden",
				ResourceName: "hidden",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:hidden\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-hidden",
				LastModified: now,
			},
		},
	}
	h := &DavServer{store: &store.Store{
		Calendars:        calRepo,
		Events:           eventRepo,
		DeletedResources: &fakeDeletedResourceRepo{},
		ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/calendars/2/hidden", PrincipalHref: "/dav/principals/1/", IsGrant: false, Privilege: "read"},
		}},
	}}

	body := `<D:sync-collection xmlns:D="DAV:"><D:sync-token>` + buildSyncToken("cal", 2, now.Add(-time.Hour)) + `</D:sync-token></D:sync-collection>`
	req := httptest.NewRequest("REPORT", "/dav/calendars/2/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()

	h.Report(rr, req)

	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "hidden.ics") {
		t.Fatalf("expected sync response for ACL-hidden event, got %s", respBody)
	}
	if !strings.Contains(respBody, "404 Not Found") {
		t.Fatalf("expected ACL-hidden event to be emitted as deleted response, got %s", respBody)
	}
}

func TestReportCalendarSyncCollectionDoesNotRepeatACLHiddenTombstoneAfterTokenAdvances(t *testing.T) {
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: 9, Name: "Shared", CTag: 4, UpdatedAt: now},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:hidden": {
				CalendarID:   2,
				UID:          "hidden",
				ResourceName: "hidden",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:hidden\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-hidden",
				LastModified: now,
			},
		},
	}
	h := &DavServer{store: &store.Store{
		Calendars:        calRepo,
		Events:           eventRepo,
		DeletedResources: &fakeDeletedResourceRepo{},
		ACLEntries: &fakeACLRepo{entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/calendars/2/hidden", PrincipalHref: "/dav/principals/1/", IsGrant: false, Privilege: "read"},
		}},
	}}

	firstBody := `<D:sync-collection xmlns:D="DAV:"><D:sync-token>` + buildSyncToken("cal", 2, now.Add(-time.Hour)) + `</D:sync-token></D:sync-collection>`
	firstReq := httptest.NewRequest("REPORT", "/dav/calendars/2/", strings.NewReader(firstBody))
	firstReq = firstReq.WithContext(auth.WithUser(firstReq.Context(), &store.User{ID: 1}))
	firstRR := httptest.NewRecorder()
	h.Report(firstRR, firstReq)
	if firstRR.Code != http.StatusMultiStatus {
		t.Fatalf("expected first sync 207, got %d: %s", firstRR.Code, firstRR.Body.String())
	}
	if !strings.Contains(firstRR.Body.String(), "hidden.ics") {
		t.Fatalf("expected first incremental sync to include hidden tombstone, got %s", firstRR.Body.String())
	}

	secondBody := `<D:sync-collection xmlns:D="DAV:"><D:sync-token>` + buildSyncToken("cal", 2, now) + `</D:sync-token></D:sync-collection>`
	secondReq := httptest.NewRequest("REPORT", "/dav/calendars/2/", strings.NewReader(secondBody))
	secondReq = secondReq.WithContext(auth.WithUser(secondReq.Context(), &store.User{ID: 1}))
	secondRR := httptest.NewRecorder()
	h.Report(secondRR, secondReq)
	if secondRR.Code != http.StatusMultiStatus {
		t.Fatalf("expected second sync 207, got %d: %s", secondRR.Code, secondRR.Body.String())
	}
	if strings.Contains(secondRR.Body.String(), "hidden.ics") {
		t.Fatalf("expected advanced sync token to suppress repeated hidden tombstone, got %s", secondRR.Body.String())
	}
}

func TestReportAddressBookSyncCollectionViaHandler(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts", CTag: 1, UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:alice": {AddressBookID: 3, UID: "alice", RawVCard: "VCARD", ETag: "e", LastModified: now},
		},
	}
	deletedRepo := &fakeDeletedResourceRepo{
		deleted: []store.DeletedResource{
			{ResourceType: "contact", CollectionID: 3, UID: "bob", DeletedAt: now},
		},
	}
	contactRepo.tombstones = deletedRepo
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, DeletedResources: deletedRepo}}
	body := `<D:sync-collection xmlns:D="DAV:"><D:sync-token>` + buildSyncToken("card", 3, now.Add(-time.Hour)) + `</D:sync-token></D:sync-collection>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/3/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rr.Code)
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "alice.vcf") || !strings.Contains(respBody, "bob.vcf") {
		t.Fatalf("expected sync responses for contact and deleted resource, got %s", respBody)
	}
}

func TestReportAddressBookSyncCollectionUsesStoredResourceNames(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts", CTag: 1, UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:shared-uid": {AddressBookID: 3, UID: "shared-uid", ResourceName: "first", RawVCard: "VCARD", ETag: "e", LastModified: now},
		},
	}
	deletedRepo := &fakeDeletedResourceRepo{
		deleted: []store.DeletedResource{
			{ResourceType: "contact", CollectionID: 3, UID: "gone-uid", ResourceName: "former", DeletedAt: now},
		},
	}
	contactRepo.tombstones = deletedRepo
	h := &DavServer{store: &store.Store{AddressBooks: bookRepo, Contacts: contactRepo, DeletedResources: deletedRepo}}
	body := `<D:sync-collection xmlns:D="DAV:"><D:sync-token>` + buildSyncToken("card", 3, now.Add(-time.Hour)) + `</D:sync-token></D:sync-collection>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/3/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d", rr.Code)
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "first.vcf") || !strings.Contains(respBody, "former.vcf") {
		t.Fatalf("expected sync responses to use stored resource names, got %s", respBody)
	}
	if strings.Contains(respBody, "shared-uid.vcf") || strings.Contains(respBody, "gone-uid.vcf") {
		t.Fatalf("sync responses should not fall back to UID-derived hrefs when resource names exist, got %s", respBody)
	}
}

func TestReportAddressBookSyncCollectionUsesCollectionACLAfterObjectDelete(t *testing.T) {
	now := store.Now()
	bookRepo := &fakeAddressBookRepo{
		books: map[int64]*store.AddressBook{
			3: {ID: 3, UserID: 1, Name: "Contacts", CTag: 1, UpdatedAt: now},
		},
	}
	contactRepo := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"3:secret": {AddressBookID: 3, UID: "secret", ResourceName: "secret", RawVCard: buildVCard("3.0", "UID:secret", "FN:Secret Person"), ETag: "secret-etag", LastModified: now},
		},
	}
	deletedRepo := &fakeDeletedResourceRepo{
		deleted: []store.DeletedResource{
			{ResourceType: "contact", CollectionID: 3, UID: "public", ResourceName: "public", DeletedAt: now},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/addressbooks/3", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
			{ResourcePath: "/dav/addressbooks/3/secret", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
		},
	}
	contactRepo.tombstones = deletedRepo
	st := &store.Store{
		AddressBooks:     bookRepo,
		Contacts:         contactRepo,
		DeletedResources: deletedRepo,
		ACLEntries:       aclRepo,
		Locks:            &fakeLockRepo{},
	}
	contact, err := contactRepo.GetByResourceName(context.Background(), 3, "secret")
	if err != nil || contact == nil {
		t.Fatalf("GetByResourceName() = %#v, %v", contact, err)
	}
	if err := st.DeleteContactAndState(context.Background(), 3, store.ContactDAVResourceState(contact), "/dav/addressbooks/3/secret", nil); err != nil {
		t.Fatalf("DeleteContactAndState() error = %v", err)
	}
	deletedRepo.deleted = append(deletedRepo.deleted, store.DeletedResource{
		ResourceType: "contact",
		CollectionID: 3,
		UID:          "secret",
		ResourceName: "secret",
		DeletedAt:    now,
	})

	h := &DavServer{store: st}
	body := `<D:sync-collection xmlns:D="DAV:"><D:sync-token>` + buildSyncToken("card", 3, now.Add(-time.Hour)) + `</D:sync-token></D:sync-collection>`
	req := httptest.NewRequest("REPORT", "/dav/addressbooks/3/", strings.NewReader(body))
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}))
	rr := httptest.NewRecorder()
	h.Report(rr, req)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("expected 207, got %d: %s", rr.Code, rr.Body.String())
	}
	respBody := rr.Body.String()
	if !strings.Contains(respBody, "public.vcf") {
		t.Fatalf("expected collection-level read grant to expose unrelated deleted tombstones, got %s", respBody)
	}
	if !strings.Contains(respBody, "secret.vcf") {
		t.Fatalf("expected deleted object ACL cleanup to leave tombstone visibility governed by the collection, got %s", respBody)
	}
}
