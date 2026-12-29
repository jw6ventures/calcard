package dav

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// multigetHrefForms are the ways a multiget href can spell a member of a
// collection storing plain-NNN and dotted-NNN.txt, or miss one.
var multigetHrefForms = []struct {
	name   string
	member func(i int, extension string) string
	status int
}{
	{"collection extension", func(i int, extension string) string { return fmt.Sprintf("plain-%03d%s", i, extension) }, http.StatusOK},
	{"no extension", func(i int, _ string) string { return fmt.Sprintf("plain-%03d", i) }, http.StatusOK},
	{"other extension", func(i int, _ string) string { return fmt.Sprintf("dotted-%03d.txt", i) }, http.StatusOK},
	{"legacy alias", func(i int, _ string) string { return fmt.Sprintf("plain-%03d.2026", i) }, http.StatusOK},
	{"missing", func(i int, _ string) string { return fmt.Sprintf("gone-%03d.txt", i) }, http.StatusNotFound},
}

// A multiget resolves the names of all its hrefs in one read, whatever
// extension they carry, so within one page of member metadata its query count
// is the same for ten hrefs as for hundreds, and past a page it is at most
// that one read more than hrefs that need no resolution cost.
func TestPostgres_MultigetQueriesDoNotGrowWithHrefs(t *testing.T) {
	const members = multistatusPageSize + 44
	database, queries := newDAVPostgresStoreCountingQueries(t)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "Many"})
	if err != nil {
		t.Fatal(err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Many"})
	if err != nil {
		t.Fatal(err)
	}
	for i := range members {
		for _, name := range []string{fmt.Sprintf("plain-%03d", i), fmt.Sprintf("dotted-%03d.txt", i)} {
			if _, err := database.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: name, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(name)), ETag: name}); err != nil {
				t.Fatal(err)
			}
			if _, err := database.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: name, ResourceName: name, RawVCard: buildVCard("3.0", "UID:"+name, "FN:"+name), ETag: name}); err != nil {
				t.Fatal(err)
			}
		}
	}
	h := NewDavServer(Options{Store: database})

	for _, collection := range []struct{ report, path, depth, extension string }{
		{"calendar-multiget", calendarCollectionResourcePath(cal.ID) + "/", "1", ".ics"},
		{"addressbook-multiget", addressBookCollectionResourcePath(book.ID) + "/", "0", ".vcf"},
	} {
		queriesFor := func(t *testing.T, member func(i int, extension string) string, status, count int) int {
			t.Helper()
			hrefs := make([]string, count)
			for i := range hrefs {
				hrefs[i] = collection.path + member(i, collection.extension)
			}
			body := singleHrefMultiget(collection.report, strings.Join(hrefs, "</D:href><D:href>"))
			queries.reset()
			rr := serveDirectAs(h, user, "REPORT", collection.path, collection.depth, body)
			sent := queries.count()
			ms := decodeMultistatus(t, rr)
			if len(ms.Responses) != count {
				t.Fatalf("responses = %d, want one per href, %d", len(ms.Responses), count)
			}
			for i, resp := range ms.Responses {
				got := resp.Status
				if len(resp.Propstats) > 0 {
					got = resp.Propstats[0].Status
				}
				if len(resp.Hrefs) != 1 || resp.Hrefs[0] != hrefs[i] || !strings.Contains(got, fmt.Sprint(status)) {
					t.Fatalf("response %d = %v %q, want %s %d", i, resp.Hrefs, got, hrefs[i], status)
				}
			}
			return sent
		}

		ordinary := queriesFor(t, multigetHrefForms[0].member, http.StatusOK, members)
		for _, form := range multigetHrefForms {
			t.Run(collection.report+"/"+form.name, func(t *testing.T) {
				few := queriesFor(t, form.member, form.status, 10)
				many := queriesFor(t, form.member, form.status, multistatusPageSize)
				if many != few {
					t.Errorf("queries = %d for 10 hrefs, %d for %d; want no growth:\n%s", few, many, multistatusPageSize, queries.summary())
				}
				if paged := queriesFor(t, form.member, form.status, members); paged > ordinary+1 {
					t.Errorf("queries = %d for %d hrefs, want at most one more than the %d of ordinary names:\n%s", paged, members, ordinary, queries.summary())
				}
			})
		}
	}
}

// The collection names a multiget's hrefs carry are all resolved from one
// read of the user's collections, so naming hundreds of collections costs no
// more queries than naming ten.
func TestPostgres_MultigetQueriesDoNotGrowWithCollectionNames(t *testing.T) {
	database, queries := newDAVPostgresStoreCountingQueries(t)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "Target"})
	if err != nil {
		t.Fatal(err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Target"})
	if err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: database})

	for _, collection := range []struct{ report, prefix, path string }{
		{"calendar-multiget", calendarPrefix, calendarCollectionResourcePath(cal.ID) + "/"},
		{"addressbook-multiget", addressBookPrefix, addressBookCollectionResourcePath(book.ID) + "/"},
	} {
		t.Run(collection.report, func(t *testing.T) {
			queriesFor := func(count int) (int, string) {
				t.Helper()
				want := make([]multigetStatus, count)
				for i := range want {
					want[i] = multigetStatus{fmt.Sprintf("%s/none-%04d/x", collection.prefix, i), http.StatusNotFound}
				}
				queries.reset()
				assertMultigetStatuses(t, h, user, collection.report, collection.path, want)
				return queries.count(), queries.summary()
			}
			few, _ := queriesFor(10)
			many, summary := queriesFor(500)
			if many != few {
				t.Errorf("queries = %d for 10 collection names, %d for 500; want no growth:\n%s", few, many, summary)
			}
		})
	}
}
