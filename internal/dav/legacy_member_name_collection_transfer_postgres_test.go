package dav

import (
	"net/http"
	"slices"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// TestCalendarCollectionTransferCarriesUnaddressableMembers against the
// store: the owner's Depth: infinity COPY and its MOVE of a calendar holding
// legacy members with no path of their own write every row at the
// destination under its stored name unchanged, and a requester with no
// privilege on the collection writes nothing.
func TestPostgres_CalendarCollectionTransferCarriesUnaddressableMembers(t *testing.T) {
	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			f := newIdentityFixture(t)
			ctx := t.Context()
			sourceID := f.calendarID
			for i, name := range legacyTransferMemberNames {
				uid := "legacy-" + string(rune('a'+i))
				event := store.Event{CalendarID: sourceID, UID: uid, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(uid)), ETag: uid}
				if _, err := f.database.Events.Upsert(ctx, event); err != nil {
					t.Fatal(err)
				}
			}
			want := slices.Sorted(slices.Values(legacyTransferMemberNames))
			storedNames := func(calendarID int64) []string {
				var names []string
				for name := range storedMembersByName(t, f.database, calendarID) {
					names = append(names, name)
				}
				slices.Sort(names)
				return names
			}

			if rr := f.do(f.stranger, method, f.calendarPath+"/", "", "Destination", "/dav/calendars/stolen/", "Depth", "infinity"); rr.Code < 400 || rr.Code == http.StatusMultiStatus {
				t.Errorf("%s by a stranger = %d, want it refused: %s", method, rr.Code, rr.Body.String())
			}
			if stolen := calendarWithSlug(t, f.database, f.stranger.ID, "stolen"); stolen != nil {
				t.Errorf("%s by a stranger created calendar %d", method, stolen.ID)
			}

			rr := f.do(f.owner, method, f.calendarPath+"/", "", "Destination", "/dav/calendars/transferred/", "Depth", "infinity")
			if rr.Code != http.StatusCreated {
				t.Fatalf("%s by the owner = %d, want 201: %s", method, rr.Code, rr.Body.String())
			}
			transferred := calendarWithSlug(t, f.database, f.owner.ID, "transferred")
			if transferred == nil {
				t.Fatalf("%s left no transferred calendar", method)
			}
			if got := storedNames(transferred.ID); !slices.Equal(got, want) {
				t.Errorf("%s destination holds %q, want %q", method, got, want)
			}
			if method == "COPY" {
				if got := storedNames(sourceID); !slices.Equal(got, want) {
					t.Errorf("COPY left the source holding %q, want %q", got, want)
				}
			}
		})
	}
}
