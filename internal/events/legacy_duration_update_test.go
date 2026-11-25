package events

import (
	"context"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// A REST client edits an event by sending back the body it read, so an event
// stored while durations outside the RFC 5545 §3.3.6 grammar were accepted is
// written with each such duration spelled in the grammar, the length it was
// always read as kept.
func TestRawICSUpdateCanonicalisesStoredLegacyDurations(t *testing.T) {
	user := &store.User{ID: 1}
	legacy := []string{"DTSTART:20260601T100000Z", "DURATION:P1H", "RDATE;VALUE=PERIOD:20260605T100000Z/P2H",
		"BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:-P1W2D", "END:VALARM"}
	stored := rawICSWithEvent("legacy", legacy...)
	repo := &fakeEventRepo{events: map[string]store.Event{
		"1:legacy": {CalendarID: 1, UID: "legacy", ResourceName: "legacy", RawICAL: stored, ETag: "etag-old"},
	}}
	svc := newServiceWithRepos(true, repo)
	sent := rawICSWithEvent("legacy", append([]string{"SUMMARY:Renamed"}, legacy...)...)
	ev, _, err := svc.UpdateEvent(context.Background(), user, 1, "legacy", UpsertInput{RawICS: sent})
	if err != nil {
		t.Fatalf("UpdateEvent() error = %v", err)
	}
	want := rawICSWithEvent("legacy", "SUMMARY:Renamed", "DTSTART:20260601T100000Z", "DURATION:PT1H",
		"RDATE;VALUE=PERIOD:20260605T100000Z/PT2H", "BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:x", "TRIGGER:-P9D", "END:VALARM")
	if ev.RawICAL != want {
		t.Errorf("stored\n%q\nwant\n%q", ev.RawICAL, want)
	}
}
