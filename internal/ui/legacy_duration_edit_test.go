package ui

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/dav"
	"github.com/jw6ventures/calcard/internal/store"
)

// An event stored while durations outside the RFC 5545 §3.3.6 grammar were
// accepted can still be edited: the editor carries its alarm over, and the
// write stores the alarm's duration in the grammar's spelling of the length it
// was always read as, here nine days and one hour before the start.
func TestEditorSavesAnEventWithAStoredLegacyDuration(t *testing.T) {
	for trigger, canonical := range map[string]string{"TRIGGER:-P1W2D": "TRIGGER:-P9D", "TRIGGER:-P1H": "TRIGGER:-PT1H"} {
		t.Run(trigger, func(t *testing.T) {
			raw := calendarObject(strings.Replace(fieldedSeriesMaster, "TRIGGER:-P1W\r\n", trigger+"\r\n", 1))
			calRepo := &fakeCalendarRepo{calendars: map[int64]*store.Calendar{1: {ID: 1, UserID: 100, Name: "Work"}}}
			events := &fakeEventRepoWithUpsert{fakeEventRepo: fakeEventRepo{events: map[string]*store.Event{
				"1:fielded": {ID: 1, CalendarID: 1, UID: "fielded", ResourceName: "fielded.ics", RawICAL: raw, ETag: "e"},
			}}}
			handler := NewHandler(&config.Config{}, &store.Store{Calendars: calRepo, Events: events}, nil, dav.ValidateCalendarObject, dav.EventInstances)
			user := &store.User{ID: 100, PrimaryEmail: "owner@example.com"}
			form := fieldedSeriesForm(calendarViewModel(t, handler, user, "2026-06-01", "2026-06-16"))
			form.Set("summary", "Planning renamed")
			form.Set("etag", "e")
			w := httptest.NewRecorder()
			handler.UpdateEvent(w, eventFormRequest(t, "/calendars/1/events/fielded", "fielded", user, "America/New_York", form))
			if w.Code != http.StatusFound && w.Code != http.StatusSeeOther {
				t.Fatalf("UpdateEvent = %d, want a redirect; body: %s", w.Code, w.Body.String())
			}
			stored := events.events["1:fielded"].RawICAL
			if !strings.Contains(stored, "Planning renamed") || !strings.Contains(stored, canonical+"\r\n") {
				t.Errorf("stored event lacks the rename or %s:\n%s", canonical, stored)
			}
		})
	}
}
