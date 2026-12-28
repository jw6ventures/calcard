package dav

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestCalendarCopyAndMoveToSameDestinationAreNoOps(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			eventRepo := &fakeEventRepo{
				events: map[string]*store.Event{
					"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-event"},
				},
			}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

			req := httptest.NewRequest(method, "/dav/calendars/2/event.ics", nil)
			req.Header.Set("Destination", "https://example.com/dav/calendars/2/event.ics")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.ServeHTTP(rr, req)
			} else {
				h.ServeHTTP(rr, req)
			}

			if rr.Code != http.StatusNoContent {
				t.Fatalf("expected same-resource %s to return 204, got %d", method, rr.Code)
			}
			event, _ := eventRepo.GetByResourceName(req.Context(), 2, "event")
			if event == nil {
				t.Fatalf("expected same-resource %s to preserve the source event", method)
			}
		})
	}
}

func TestCopyMoveRejectBirthdayCalendarEndpointsExplicitly(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: validCalendarObject("event"), ETag: "etag-event"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	for _, method := range []string{"COPY", "MOVE"} {
		for _, tc := range []struct {
			name        string
			source      string
			destination string
		}{
			{name: "source", source: "/dav/calendars/-1/birthday-contact@calcard.ics", destination: "/dav/calendars/2/birthday.ics"},
			{name: "destination", source: "/dav/calendars/2/event.ics", destination: "/dav/calendars/-1/event.ics"},
		} {
			t.Run(method+"/birthday_"+tc.name, func(t *testing.T) {
				req := httptest.NewRequest(method, tc.source, nil)
				req.Header.Set("Destination", "https://example.com"+tc.destination)
				req = req.WithContext(auth.WithUser(req.Context(), user))
				rr := httptest.NewRecorder()

				if method == "COPY" {
					h.ServeHTTP(rr, req)
				} else {
					h.ServeHTTP(rr, req)
				}

				if rr.Code != http.StatusForbidden {
					t.Fatalf("expected explicit 403 for birthday %s, got %d: %s", tc.name, rr.Code, rr.Body.String())
				}
			})
		}
	}
}

func calendarOverwriteFailureFixture(method, destination string) overwriteFailureFixture {
	failure := errors.New(strings.ToLower(method) + " failed")
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag-source"},
			"3:event": {CalendarID: 3, UID: "event", ResourceName: destination, RawICAL: buildCalendarObject(buildVEvent("event", "SUMMARY:Old")), ETag: "etag-dest"},
		},
	}
	if method == "COPY" {
		eventRepo.copyErr = failure
	} else {
		eventRepo.moveErr = failure
	}
	return overwriteFailureFixture{
		h: &DavServer{store: &store.Store{Calendars: copyMoveCalendarRepo(), Events: eventRepo}},
		destinationETag: func(ctx context.Context) (string, bool) {
			got, _ := eventRepo.GetByResourceName(ctx, 3, destination)
			if got == nil {
				return "", false
			}
			return got.ETag, true
		},
		eagerDeletes: func() int { return len(eventRepo.deleted) },
	}
}

func atomicMoveCalendarServer(source string, moveErr, aclMoveErr error) (*DavServer, *fakeEventRepo) {
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: source, ETag: "etag-source"},
		},
		moveErr: moveErr,
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/2/event", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "read"},
		},
		moveResourcePathErr: aclMoveErr,
	}
	return &DavServer{store: &store.Store{Calendars: copyMoveCalendarRepo(), Events: eventRepo, CalendarTransfers: eventRepo, ACLEntries: aclRepo}}, eventRepo
}

func TestCalendarMoveUsesExplicitAtomicBackend(t *testing.T) {
	user := &store.User{ID: 1}
	const source, destination = "/dav/calendars/2/event.ics", "/dav/calendars/3/moved.ics"

	t.Run("calendar move rebinding succeeds", func(t *testing.T) {
		h, eventRepo := atomicMoveCalendarServer(buildCalendarObject(buildVEvent("event")), nil, nil)
		req := newCopyMoveRequest("MOVE", source, destination, user)

		rr := serve(h, nil, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("expected 201, got %d: %s", rr.Code, rr.Body.String())
		}
		if moved, _ := eventRepo.GetByResourceName(req.Context(), 3, "moved"); moved == nil {
			t.Fatal("expected destination event after successful move")
		}
		if src, _ := eventRepo.GetByResourceName(req.Context(), 2, "event"); src != nil {
			t.Fatalf("expected source event to be removed after move, got %#v", src)
		}
	})

	t.Run("calendar move surfaces atomic backend failure", func(t *testing.T) {
		h, eventRepo := atomicMoveCalendarServer(buildCalendarObject(buildVEvent("event", "SUMMARY:Source")), errors.New("atomic transfer failed"), errors.New("acl move failed"))
		req := newCopyMoveRequest("MOVE", source, destination, user)

		rr := serve(h, nil, req)

		if rr.Code != http.StatusInternalServerError {
			t.Fatalf("expected 500, got %d: %s", rr.Code, rr.Body.String())
		}
		if source, _ := eventRepo.GetByResourceName(req.Context(), 2, "event"); source == nil {
			t.Fatal("atomic backend failure mutated the source")
		}
	})
}

func TestMoveCalendarEventToAnotherCalendarRequiresSourceReadPrivilege(t *testing.T) {
	owner := &store.User{ID: 1}
	delegate := &store.User{ID: 2}
	calRepo := &fakeCalendarRepo{
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: delegate.ID, Name: "Destination"},
			9: {ID: 9, UserID: owner.ID, Name: "Shared"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"9:secret": {
				CalendarID:   9,
				UID:          "secret",
				ResourceName: "secret",
				RawICAL:      buildCalendarObject(buildVEvent("secret")),
				ETag:         "etag-secret",
			},
		},
	}
	aclRepo := &fakeACLRepo{entries: []store.ACLEntry{
		{ResourcePath: "/dav/calendars/9", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/9", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "unbind"},
		{ResourcePath: "/dav/calendars/9/secret", PrincipalHref: "/dav/principals/2/", IsGrant: false, Privilege: "read"},
		{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		{ResourcePath: "/dav/calendars/2", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "bind"},
	}}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo, ACLEntries: aclRepo}}

	req := httptest.NewRequest("MOVE", "/dav/calendars/9/secret.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/copied.ics")
	req = req.WithContext(auth.WithUser(req.Context(), delegate))
	rr := httptest.NewRecorder()

	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound || strings.Contains(rr.Body.String(), "need-privileges") {
		t.Fatalf("MOVE without source read = %d, want a plain 404: %s", rr.Code, rr.Body.String())
	}
	if source, _ := eventRepo.GetByResourceName(req.Context(), 9, "secret"); source == nil {
		t.Fatal("refused MOVE removed the source")
	}
	if destination, _ := eventRepo.GetByResourceName(req.Context(), 2, "copied"); destination != nil {
		t.Fatalf("refused MOVE created %#v", destination)
	}
}

func freshETagCalendarServer() *DavServer {
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag-source"},
			"3:event": {CalendarID: 3, UID: "event", ResourceName: "copied", RawICAL: buildCalendarObject(buildVEvent("event", "SUMMARY:Old")), ETag: "etag-dest"},
		},
	}
	return &DavServer{store: &store.Store{Calendars: copyMoveCalendarRepo(), Events: eventRepo, CalendarTransfers: eventRepo}}
}

// lookupFailureEvents holds a source event and an event of the same UID already
// at destination in the second calendar.
func lookupFailureEvents(destination string) *fakeEventRepo {
	const (
		source = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
		old    = "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nSUMMARY:Old\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	)
	return &fakeEventRepo{
		events: map[string]*store.Event{
			"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: source, ETag: "etag-source"},
			"3:event": {CalendarID: 3, UID: "event", ResourceName: destination, RawICAL: old, ETag: "etag-dest"},
		},
	}
}

func TestCalendarCopyAndMoveFailClosedOnDestinationLookupErrors(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := copyMoveCalendarRepo()

	t.Run("positive copy succeeds when destination lookups succeed", func(t *testing.T) {
		eventRepo := &fakeEventRepo{
			events: map[string]*store.Event{
				"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "etag-source"},
			},
		}
		h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo}}
		req := newCopyMoveRequest("COPY", "/dav/calendars/2/event.ics", "/dav/calendars/3/copied.ics", user)

		rr := serve(h, nil, req)

		if rr.Code != http.StatusCreated {
			t.Fatalf("expected successful copy to return 201, got %d: %s", rr.Code, rr.Body.String())
		}
		if copied, _ := eventRepo.GetByResourceName(req.Context(), 3, "copied"); copied == nil {
			t.Fatal("expected destination event to be created")
		}
	})

	tests := []struct {
		name        string
		method      string
		destination string
		failure     string
		fail        func(*fakeEventRepo)
		recover     func(*fakeEventRepo)
	}{
		{
			name:        "negative copy returns 500 on destination resource lookup error",
			method:      "COPY",
			destination: "copied",
			failure:     "destination lookup failure",
			fail: func(r *fakeEventRepo) {
				r.getByResourceNameErr = errors.New("resource lookup failed")
				r.getByResourceNameKey = "3:copied"
			},
			recover: func(r *fakeEventRepo) { r.getByResourceNameErr = nil },
		},
		{
			name:        "negative move returns 500 on destination UID lookup error",
			method:      "MOVE",
			destination: "moved",
			failure:     "destination UID lookup failure",
			fail: func(r *fakeEventRepo) {
				r.getByUIDErr = errors.New("uid lookup failed")
				r.getByUIDErrKey = "3:event"
			},
			recover: func(r *fakeEventRepo) { r.getByUIDErr = nil },
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			eventRepo := lookupFailureEvents(tc.destination)
			tc.fail(eventRepo)
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}
			req := newCopyMoveRequest(tc.method, "/dav/calendars/2/event.ics", "/dav/calendars/3/"+tc.destination+".ics", user)

			rr := serve(h, nil, req)

			if rr.Code != http.StatusInternalServerError {
				t.Fatalf("expected %s to return 500, got %d: %s", tc.failure, rr.Code, rr.Body.String())
			}
			tc.recover(eventRepo)
			if dest, _ := eventRepo.GetByResourceName(req.Context(), 3, tc.destination); dest == nil || dest.ETag != "etag-dest" {
				t.Fatalf("expected destination event to remain unchanged, got %#v", dest)
			}
			if src, _ := eventRepo.GetByResourceName(req.Context(), 2, "event"); src == nil {
				t.Fatalf("expected source event to remain after failed %s", strings.ToLower(tc.method))
			}
		})
	}
}

func TestCalendarCopyAndMoveRejectDestinationUIDConflict(t *testing.T) {
	user := &store.User{ID: 1}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{
				accessible: []store.CalendarAccess{
					{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Source"}, Editor: true},
					{Calendar: store.Calendar{ID: 3, UserID: 1, Name: "Destination"}, Editor: true},
				},
			}
			eventRepo := &fakeEventRepo{
				events: map[string]*store.Event{
					"2:event": {CalendarID: 2, UID: "event", ResourceName: "original", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-source"},
					"3:event": {CalendarID: 3, UID: "event", ResourceName: "existing", RawICAL: "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:event\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "etag-dest"},
				},
			}
			h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

			req := httptest.NewRequest(method, "/dav/calendars/2/original.ics", nil)
			req.Header.Set("Destination", "https://example.com/dav/calendars/3/renamed.ics")
			req.Header.Set("Overwrite", "F")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.ServeHTTP(rr, req)
			} else {
				h.ServeHTTP(rr, req)
			}

			if rr.Code != http.StatusConflict {
				t.Fatalf("expected %s with destination UID conflict to return 409, got %d: %s", method, rr.Code, rr.Body.String())
			}
			if !strings.Contains(rr.Body.String(), "no-uid-conflict") {
				t.Fatalf("expected %s conflict body to contain no-uid-conflict, got %s", method, rr.Body.String())
			}
			dest, _ := eventRepo.GetByResourceName(req.Context(), 3, "existing")
			if dest == nil || dest.UID != "event" {
				t.Fatalf("expected %s to preserve the existing destination event, got %#v", method, dest)
			}
			renamed, _ := eventRepo.GetByResourceName(req.Context(), 3, "renamed")
			if renamed != nil {
				t.Fatalf("expected %s to leave the requested destination href absent, got %#v", method, renamed)
			}
			source, _ := eventRepo.GetByResourceName(req.Context(), 2, "original")
			if source == nil || source.UID != "event" {
				t.Fatalf("expected %s to preserve the source event, got %#v", method, source)
			}
		})
	}
}

func TestMoveCalendarEventOverwriteWithinSameCalendarReplacesDestination(t *testing.T) {
	user := &store.User{ID: 1}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:source":      {CalendarID: 2, UID: "source", ResourceName: "original", RawICAL: buildCalendarObject(buildVEvent("source", "SUMMARY:Source")), ETag: "etag-source"},
			"2:destination": {CalendarID: 2, UID: "destination", ResourceName: "renamed", RawICAL: buildCalendarObject(buildVEvent("destination", "SUMMARY:Destination")), ETag: "etag-dest"},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo}}

	req := httptest.NewRequest("MOVE", "/dav/calendars/2/original.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/renamed.ics")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite MOVE within same calendar to return 204, got %d: %s", rr.Code, rr.Body.String())
	}
	source, _ := eventRepo.GetByResourceName(req.Context(), 2, "original")
	if source != nil {
		t.Fatalf("expected old source href to be removed, got %#v", source)
	}
	moved, _ := eventRepo.GetByResourceName(req.Context(), 2, "renamed")
	if moved == nil || moved.UID != "source" {
		t.Fatalf("expected destination href to point at moved source event, got %#v", moved)
	}
	replaced, _ := eventRepo.GetByUID(req.Context(), 2, "destination")
	if replaced != nil {
		t.Fatalf("expected overwritten destination event to be removed, got %#v", replaced)
	}
	events, _ := eventRepo.ListForCalendar(req.Context(), 2)
	if len(events) != 1 {
		t.Fatalf("expected overwrite MOVE to leave one event in the calendar, got %#v", events)
	}
}

func TestMoveCalendarEventOverwriteClearsDestinationTombstone(t *testing.T) {
	user := &store.User{ID: 1}
	deletedRepo := &fakeDeletedResourceRepo{}
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"2:source":      {CalendarID: 2, UID: "source", ResourceName: "original", RawICAL: buildCalendarObject(buildVEvent("source", "SUMMARY:Source")), ETag: "etag-source"},
			"2:destination": {CalendarID: 2, UID: "destination", ResourceName: "renamed", RawICAL: buildCalendarObject(buildVEvent("destination", "SUMMARY:Destination")), ETag: "etag-dest"},
		},
		overwriteMoveDeletedRepo: deletedRepo,
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo, CalendarTransfers: eventRepo, DeletedResources: deletedRepo}}

	req := httptest.NewRequest("MOVE", "/dav/calendars/2/original.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/renamed.ics")
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite MOVE within same calendar to return 204, got %d: %s", rr.Code, rr.Body.String())
	}
	tombstones := deletedRepo.collectionTombstones("event", 2)
	for _, tombstone := range tombstones {
		if tombstone.ResourceName == "renamed" {
			t.Fatalf("expected overwrite MOVE to clear destination tombstone, got %#v", tombstones)
		}
	}
}

func TestCalendarCopyRequiresReadAccessToSource(t *testing.T) {
	owner := &store.User{ID: 1}
	attacker := &store.User{ID: 2}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 9, UserID: owner.ID, Name: "Private"}, Editor: true},
			},
			attacker.ID: {
				{Calendar: store.Calendar{ID: 2, UserID: attacker.ID, Name: "Mine"}, Editor: true},
			},
		},
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: attacker.ID, Name: "Mine"},
			9: {ID: 9, UserID: owner.ID, Name: "Private"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"9:secret": {
				CalendarID:   9,
				UID:          "secret",
				ResourceName: "secret",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:secret\r\nSUMMARY:Top Secret\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-secret",
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	req := httptest.NewRequest("COPY", "/dav/calendars/9/secret.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/copied.ics")
	req = req.WithContext(auth.WithUser(req.Context(), attacker))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected unauthorized source COPY to return 404, got %d: %s", rr.Code, rr.Body.String())
	}
	if copied, _ := eventRepo.GetByResourceName(req.Context(), 2, "copied"); copied != nil {
		t.Fatalf("expected COPY to leave destination untouched, got %#v", copied)
	}
}

func TestCalendarMoveRejectsUnauthorizedSourceBeforeEventLookup(t *testing.T) {
	owner := &store.User{ID: 1}
	attacker := &store.User{ID: 2}
	calRepo := &fakeCalendarRepo{
		accessibleByUser: map[int64][]store.CalendarAccess{
			owner.ID: {
				{Calendar: store.Calendar{ID: 9, UserID: owner.ID, Name: "Private"}, Editor: true},
			},
			attacker.ID: {
				{Calendar: store.Calendar{ID: 2, UserID: attacker.ID, Name: "Mine"}, Editor: true},
			},
		},
		calendars: map[int64]*store.Calendar{
			2: {ID: 2, UserID: attacker.ID, Name: "Mine"},
			9: {ID: 9, UserID: owner.ID, Name: "Private"},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"9:secret": {
				CalendarID:   9,
				UID:          "secret",
				ResourceName: "secret",
				RawICAL:      "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:secret\r\nSUMMARY:Top Secret\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n",
				ETag:         "etag-secret",
			},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: eventRepo}}

	req := httptest.NewRequest("MOVE", "/dav/calendars/9/secret.ics", nil)
	req.Header.Set("Destination", "https://example.com/dav/calendars/2/copied.ics")
	req = req.WithContext(auth.WithUser(req.Context(), attacker))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)

	if rr.Code != http.StatusNotFound {
		t.Fatalf("expected unauthorized source MOVE to return 404, got %d: %s", rr.Code, rr.Body.String())
	}
	if eventRepo.resourceLookupCount != 0 {
		t.Fatalf("expected MOVE to reject unauthorized source before loading the event, got %d lookups", eventRepo.resourceLookupCount)
	}
}

// overwriteRebindingACL grants the delegate (principal 2) read on the source
// collection, everything on the destination object but the right to unbind it
// from its collection, and for MOVE unbind on the source collection.
func overwriteRebindingACL(root, method string) []store.ACLEntry {
	entries := []store.ACLEntry{
		delegateACE(root+"/5", "read", true),
		delegateACE(root+"/6/renamed", "write-content", true),
		delegateACE(root+"/6/renamed", "write-properties", true),
		delegateACE(root+"/6/renamed", "read", true),
		delegateACE(root+"/6", "bind", true),
		delegateACE(root+"/6", "unbind", false),
	}
	if method == "MOVE" {
		entries = append(entries, delegateACE(root+"/5", "unbind", true))
	}
	return entries
}

func TestCalendarCopyAndMoveOverwriteDifferentUIDDestinationRequiresRebindingPrivileges(t *testing.T) {
	now := store.Now()
	delegate := &store.User{ID: 2, PrimaryEmail: "delegate@example.com"}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			calRepo := &fakeCalendarRepo{
				calendars: map[int64]*store.Calendar{
					5: {ID: 5, UserID: 1, Name: "Source", UpdatedAt: now},
					6: {ID: 6, UserID: 1, Name: "Destination", UpdatedAt: now},
				},
			}
			eventRepo := &fakeEventRepo{
				events: map[string]*store.Event{
					"5:alice": {CalendarID: 5, UID: "alice", ResourceName: "alice", RawICAL: buildCalendarObject(buildVEvent("alice", "SUMMARY:Alice")), ETag: "etag-a", LastModified: now},
					"6:bob":   {CalendarID: 6, UID: "bob", ResourceName: "renamed", RawICAL: buildCalendarObject(buildVEvent("bob", "SUMMARY:Bob")), ETag: "etag-b", LastModified: now},
				},
			}
			h := &DavServer{store: &store.Store{
				Calendars:  calRepo,
				Events:     eventRepo,
				Locks:      &fakeLockRepo{},
				ACLEntries: &fakeACLRepo{entries: overwriteRebindingACL("/dav/calendars", method)},
			}}
			req := newCopyMoveRequest(method, "/dav/calendars/5/alice.ics", "/dav/calendars/6/renamed.ics", delegate)

			rr := serve(h, nil, req)

			if rr.Code != http.StatusForbidden {
				t.Fatalf("expected overwrite %s without rebinding privileges to be rejected, got %d: %s", method, rr.Code, rr.Body.String())
			}
			assertBodyMentions(t, "overwrite "+method+" rejection", rr.Body.String(),
				[]string{"<D:need-privileges>", "<D:href>/dav/calendars/6</D:href>", "<D:unbind/>"}, nil)
			dest, _ := eventRepo.GetByResourceName(req.Context(), 6, "renamed")
			if dest == nil || dest.UID != "bob" {
				t.Fatalf("expected %s to preserve the existing destination event, got %#v", method, dest)
			}
			src, _ := eventRepo.GetByUID(req.Context(), 5, "alice")
			if src == nil {
				t.Fatalf("expected %s to preserve the source event on forbidden overwrite", method)
			}
		})
	}
}

func TestCopyCalendarOverwriteClearsDestinationDAVState(t *testing.T) {
	owner := &store.User{ID: 1, PrimaryEmail: "owner@example.com"}
	now := store.Now()
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 5, UserID: owner.ID, Name: "Source", UpdatedAt: now}, Editor: true},
			{Calendar: store.Calendar{ID: 6, UserID: owner.ID, Name: "Destination", UpdatedAt: now}, Editor: true},
		},
		calendars: map[int64]*store.Calendar{
			5: {ID: 5, UserID: owner.ID, Name: "Source", UpdatedAt: now},
			6: {ID: 6, UserID: owner.ID, Name: "Destination", UpdatedAt: now},
		},
	}
	eventRepo := &fakeEventRepo{
		events: map[string]*store.Event{
			"5:alice": {CalendarID: 5, UID: "alice", ResourceName: "alice", RawICAL: buildCalendarObject(buildVEvent("alice", "SUMMARY:Alice")), ETag: "etag-a", LastModified: now},
			"6:bob":   {CalendarID: 6, UID: "bob", ResourceName: "renamed", RawICAL: buildCalendarObject(buildVEvent("bob", "SUMMARY:Bob")), ETag: "etag-b", LastModified: now},
		},
	}
	destToken := "opaquelocktoken:dest-calendar-lock"
	lockRepo := &fakeLockRepo{
		locks: map[string]*store.Lock{
			destToken: {
				Token:        destToken,
				ResourcePath: "/dav/calendars/6/renamed",
				UserID:       owner.ID,
				LockScope:    "exclusive",
				LockType:     "write",
				Depth:        "0",
				ExpiresAt:    time.Now().Add(time.Hour),
			},
		},
	}
	aclRepo := &fakeACLRepo{
		entries: []store.ACLEntry{
			{ResourcePath: "/dav/calendars/6/renamed", PrincipalHref: "/dav/principals/2/", IsGrant: true, Privilege: "read"},
		},
	}
	h := &DavServer{store: &store.Store{
		Calendars:         calRepo,
		Events:            eventRepo,
		CalendarTransfers: eventRepo,
		Locks:             lockRepo,
		ACLEntries:        aclRepo,
	}}

	copyReq := httptest.NewRequest("COPY", "/dav/calendars/5/alice.ics", nil)
	copyReq.Header.Set("Destination", "https://example.com/dav/calendars/6/renamed.ics")
	copyReq.Header.Set("Overwrite", "T")
	copyReq.Header.Set("If", "</dav/calendars/6/renamed.ics> (<"+destToken+">)")
	copyReq = copyReq.WithContext(auth.WithUser(copyReq.Context(), owner))
	copyRR := httptest.NewRecorder()
	h.ServeHTTP(copyRR, copyReq)

	if copyRR.Code != http.StatusNoContent {
		t.Fatalf("expected overwrite COPY to succeed, got %d: %s", copyRR.Code, copyRR.Body.String())
	}
	if _, ok := lockRepo.locks[destToken]; !ok {
		t.Fatalf("expected overwrite COPY to preserve destination lock state, got %#v", lockRepo.locks)
	}
}

func TestCopyMoveAmbiguousSourceCalendarReturns409(t *testing.T) {
	calRepo := &fakeCalendarRepo{
		accessible: []store.CalendarAccess{
			{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Dup"}, Editor: true},
			{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Dup"}, Editor: true},
		},
	}
	h := &DavServer{store: &store.Store{Calendars: calRepo, Events: &fakeEventRepo{}}}
	user := &store.User{ID: 1}

	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			req := httptest.NewRequest(method, "/dav/calendars/Dup/event.ics", nil)
			req.Header.Set("Destination", "/dav/calendars/1/copy.ics")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()

			if method == "COPY" {
				h.ServeHTTP(rr, req)
			} else {
				h.ServeHTTP(rr, req)
			}

			if rr.Code != http.StatusConflict {
				t.Fatalf("%s with ambiguous source calendar = %d, want 409: %s", method, rr.Code, rr.Body.String())
			}
		})
	}
}
