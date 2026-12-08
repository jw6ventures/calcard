package dav

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// segmentResolutionServer serves user 1 these calendars:
//
//	1  own,    slug "work",   name "Work"
//	2  own,    slug "home",   name "work"    (a displayname equal to 1's slug)
//	3  shared, slug "work",   name "Theirs"  (another owner's slug equal to 1's)
//	4  own,    no slug,       name "legacy"
//	5  shared, slug "legacy", name "Other"   (a share whose slug is 4's name)
//	6  shared, slug "team",   name "Team A"
//	7  shared, slug "team",   name "Team B"  (two shares bound equally)
func segmentResolutionServer() (*DavServer, *store.User) {
	slug := func(s string) *string { return &s }
	calendars := []store.Calendar{
		{ID: 1, UserID: 1, Name: "Work", Slug: slug("work")},
		{ID: 2, UserID: 1, Name: "work", Slug: slug("home")},
		{ID: 3, UserID: 2, Name: "Theirs", Slug: slug("work")},
		{ID: 4, UserID: 1, Name: "legacy"},
		{ID: 5, UserID: 2, Name: "Other", Slug: slug("legacy")},
		{ID: 6, UserID: 2, Name: "Team A", Slug: slug("team")},
		{ID: 7, UserID: 3, Name: "Team B", Slug: slug("team")},
	}
	repo := &fakeCalendarRepo{calendars: map[int64]*store.Calendar{}}
	for i := range calendars {
		calendars[i].UpdatedAt = store.Now()
		repo.accessible = append(repo.accessible, store.CalendarAccess{Calendar: calendars[i], Editor: true})
		repo.calendars[calendars[i].ID] = &calendars[i]
	}
	events := &fakeEventRepo{events: map[string]*store.Event{}}
	return &DavServer{store: &store.Store{Calendars: repo, Events: events, CalendarTransfers: events}}, &store.User{ID: 1}
}

// RFC 4791 §5.3.1 binds a new calendar at the Request-URI of its MKCALENDAR,
// which is the slug. A displayname another calendar takes later, or a share
// another owner's slug brings, must not unmap that URI: PROPFIND, PUT and
// REPORT through it keep reaching the calendar it was bound to. Only two
// calendars bound to a segment equally strongly leave it ambiguous.
func TestCalendarSegmentResolvesToTheCalendarBoundToIt(t *testing.T) {
	for _, test := range []struct {
		segment string
		calID   int64
	}{
		{segment: "work", calID: 1},
		{segment: "WORK", calID: 1},
		{segment: "home", calID: 2},
		{segment: "legacy", calID: 4},
		{segment: "Theirs", calID: 3},
	} {
		t.Run(test.segment, func(t *testing.T) {
			h, user := segmentResolutionServer()
			collection := "/dav/calendars/" + test.segment + "/"
			if rr := serveDirect(h.Put, user, newCalendarPutRequest(collection+"e.ics", strings.NewReader(buildCalendarObject(buildVEvent("e"))))); rr.Code != http.StatusCreated {
				t.Fatalf("PUT %se.ics = %d: %s", collection, rr.Code, rr.Body.String())
			}
			events := h.store.Events.(*fakeEventRepo).events
			if _, ok := events[h.store.Events.(*fakeEventRepo).key(test.calID, "e")]; !ok || len(events) != 1 {
				t.Fatalf("PUT %se.ics stored %v, want one event in calendar %d", collection, events, test.calID)
			}
			propfind := serveDirectAs(h.Propfind, user, "PROPFIND", collection, "1", getetagPropfind)
			decodeMultistatus(t, propfind).assertHrefs(t, collection, collection+"e.ics")
			report := serveDirectAs(h.Report, user, "REPORT", collection, "1", calendarQueryGetetag)
			decodeMultistatus(t, report).assertHrefs(t, collection+"e.ics")
		})
	}
}

func TestCalendarSegmentBoundEquallyByTwoSharesIsAmbiguous(t *testing.T) {
	h, user := segmentResolutionServer()
	if rr := serveDirectAs(h.Propfind, user, "PROPFIND", "/dav/calendars/team/", "0", getetagPropfind); rr.Code != http.StatusConflict {
		t.Errorf("PROPFIND /dav/calendars/team/ = %d, want 409: %s", rr.Code, rr.Body.String())
	}
}

func TestResolveCollectionIDWithoutAUserFindsNothing(t *testing.T) {
	for name, resolve := range map[string]func(*DavServer) (int64, bool, error){
		"calendar":    func(h *DavServer) (int64, bool, error) { return h.resolveCalendarID(t.Context(), nil, "work") },
		"addressbook": func(h *DavServer) (int64, bool, error) { return h.resolveAddressBookID(t.Context(), nil, "work") },
	} {
		t.Run(name, func(t *testing.T) {
			if _, ok, err := resolve(&DavServer{}); ok || !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("ok=%v err=%v, want not found", ok, err)
			}
		})
	}
}
