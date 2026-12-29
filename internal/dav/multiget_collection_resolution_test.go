package dav

import (
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// multigetStatus is one href a multiget names and the status its response owes.
type multigetStatus struct {
	href   string
	status int
}

// assertMultigetStatuses sends a multiget naming the hrefs of want and checks
// that it answers one response per href, in order, with want's statuses.
func assertMultigetStatuses(t *testing.T, h *DavServer, user *store.User, report, collection string, want []multigetStatus) {
	t.Helper()
	hrefs := make([]string, len(want))
	for i := range want {
		hrefs[i] = want[i].href
	}
	rr := serveDirectAs(h, user, "REPORT", collection, "0", singleHrefMultiget(report, strings.Join(hrefs, "</D:href><D:href>")))
	ms := decodeMultistatus(t, rr)
	if len(ms.Responses) != len(want) {
		t.Fatalf("responses = %d, want one per href, %d", len(ms.Responses), len(want))
	}
	for i, resp := range ms.Responses {
		got := resp.Status
		if len(resp.Propstats) > 0 {
			got = resp.Propstats[0].Status
		}
		if !slices.Equal(resp.Hrefs, hrefs[i:i+1]) || !strings.Contains(got, fmt.Sprint(want[i].status)) {
			t.Errorf("response %d = %v %q, want %s %d", i, resp.Hrefs, got, want[i].href, want[i].status)
		}
	}
}

// A multiget href names its collection by ID or by any segment that binds it,
// and only the collection the report runs against has its members answered:
// a segment binding another collection, none, or several equally is that
// href's 404, whichever hrefs surround it.
func TestMultigetResolvesEachCollectionSegmentOfMixedHrefs(t *testing.T) {
	t.Run("calendar-multiget", func(t *testing.T) {
		h, user := segmentResolutionServer()
		events := h.store.Events.(*fakeEventRepo)
		for calendarID := int64(1); calendarID <= 7; calendarID++ {
			events.events[events.key(calendarID, "e")] = &store.Event{CalendarID: calendarID, UID: "e", ResourceName: "e", RawICAL: buildCalendarObject(buildVEvent("e")), ETag: "e"}
		}
		assertMultigetStatuses(t, h, user, "calendar-multiget", "/dav/calendars/1/", []multigetStatus{
			{"/dav/calendars/home/e.ics", http.StatusNotFound},
			{"/dav/calendars/work/e.ics", http.StatusOK},
			{"/dav/calendars/team/e.ics", http.StatusNotFound},
			{"/dav/calendars/1/e.ics", http.StatusOK},
			{"/dav/calendars/nowhere/e.ics", http.StatusNotFound},
			{"/dav/calendars/WORK/e.ics", http.StatusOK},
			{"/dav/calendars/2/e.ics", http.StatusNotFound},
			{"/dav/calendars/Theirs/e.ics", http.StatusNotFound},
			{"/dav/calendars/work/gone.ics", http.StatusNotFound},
		})
	})

	t.Run("addressbook-multiget", func(t *testing.T) {
		books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
		contacts := &fakeContactRepo{contacts: map[string]*store.Contact{}}
		for id, name := range map[int64]string{1: "Work", 2: "Home", 3: "Team", 4: "Team"} {
			books.books[id] = &store.AddressBook{ID: id, UserID: 1, Name: name, UpdatedAt: store.Now()}
			contacts.contacts[contacts.key(id, "c")] = &store.Contact{AddressBookID: id, UID: "c", ResourceName: "c", RawVCard: buildVCard("3.0", "UID:c", "FN:C"), ETag: "c"}
		}
		h := &DavServer{store: &store.Store{AddressBooks: books, Contacts: contacts}}
		assertMultigetStatuses(t, h, &store.User{ID: 1}, "addressbook-multiget", "/dav/addressbooks/1/", []multigetStatus{
			{"/dav/addressbooks/Home/c.vcf", http.StatusNotFound},
			{"/dav/addressbooks/Work/c.vcf", http.StatusOK},
			{"/dav/addressbooks/Team/c.vcf", http.StatusNotFound},
			{"/dav/addressbooks/1/c.vcf", http.StatusOK},
			{"/dav/addressbooks/Nowhere/c.vcf", http.StatusNotFound},
			{"/dav/addressbooks/work/c.vcf", http.StatusNotFound},
			{"/dav/addressbooks/2/c.vcf", http.StatusNotFound},
			{"/dav/addressbooks/Work/gone.vcf", http.StatusNotFound},
		})
	})
}
