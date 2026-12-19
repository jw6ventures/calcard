package dav

import (
	"errors"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// An event DELETE whose own read of the event, without its body, fails
// answers 500 before the store is asked to delete, and changes nothing.
func TestEventDeleteFailsClosedOnItsOwnMetadataRead(t *testing.T) {
	events := &fakeEventRepo{
		events:                 map[string]*store.Event{"2:event": {ID: 3, CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "e"}},
		listByResourceNamesErr: errors.New("metadata read failed"),
	}
	h := &DavServer{store: &store.Store{
		Calendars: &fakeCalendarRepo{accessible: []store.CalendarAccess{{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true}}},
		Events:    events,
	}}
	if rr := serveDirectAs(h, &store.User{ID: 1}, http.MethodDelete, "/dav/calendars/2/event.ics", "", ""); rr.Code != http.StatusInternalServerError {
		t.Fatalf("DELETE = %d, want 500: %s", rr.Code, rr.Body.String())
	}
	if len(events.deleted) != 0 || events.events["2:event"] == nil || events.resourceLookupCount != 0 {
		t.Fatalf("DELETE went on past its failed read: deleted %v, store lookups %d", events.deleted, events.resourceLookupCount)
	}
}
