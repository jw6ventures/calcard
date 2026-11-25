package dav

import (
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// Rows written by earlier releases hold names with every extension stripped:
// a PUT to x.ics, x.txt or x was stored as x, and uid@host.example.com as
// uid@host.example. Each was always served and listed at its stored name plus
// the collection's extension, and still is, and still answers at the URL the
// client wrote it to. A new name with another extension, where no stored row
// answers, names a resource of its own.
func TestPostgres_RowsStoredWithStrippedNamesKeepTheirHrefs(t *testing.T) {
	f := newIdentityFixture(t)
	ctx := t.Context()
	for _, event := range []store.Event{
		{CalendarID: f.calendarID, UID: "legacy-x", ResourceName: "x"},
		{CalendarID: f.calendarID, UID: "legacy-host", ResourceName: "uid@host.example"},
	} {
		event.RawICAL = buildCalendarObject(buildVEvent(event.UID))
		event.ETag = event.UID + "-etag"
		if _, err := f.database.Events.Upsert(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	contact := store.Contact{AddressBookID: f.addressBook, UID: "legacy-alice", ResourceName: "alice@example", RawVCard: buildVCard("3.0", "UID:legacy-alice", "FN:Alice", "N:Alice;;;;"), ETag: "alice-etag"}
	if _, err := f.database.Contacts.Upsert(ctx, contact); err != nil {
		t.Fatal(err)
	}

	for href, uid := range map[string]string{
		f.calendarPath + "/x.ics":                "legacy-x",
		f.calendarPath + "/x.ICS":                "legacy-x",
		f.calendarPath + "/uid@host.example.ics": "legacy-host",
		f.bookPath + "/alice@example.vcf":        "legacy-alice",
	} {
		if rr := f.do(f.owner, http.MethodGet, href, ""); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "UID:"+uid) {
			t.Errorf("GET %s = %d, want 200 with UID %s", href, rr.Code, uid)
		}
	}
	listing := decodeMultistatus(t, f.do(f.owner, "PROPFIND", f.calendarPath+"/", getetagPropfind, "Depth", "1")).hrefs()
	for _, want := range []string{f.calendarPath + "/x.ics", f.calendarPath + "/uid@host.example.ics"} {
		if !slices.Contains(listing, want) {
			t.Errorf("calendar listing %v does not name %s", listing, want)
		}
	}

	// The client's own URLs, which base reached by stripping the last
	// extension, still reach the stored rows for every method.
	for href, uid := range map[string]string{
		f.bookPath + "/alice@example.com":        "legacy-alice",
		f.calendarPath + "/uid@host.example.com": "legacy-host",
		f.calendarPath + "/x.txt":                "legacy-x",
	} {
		if rr := f.do(f.owner, http.MethodGet, href, ""); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "UID:"+uid) {
			t.Errorf("GET %s = %d, want 200 with UID %s", href, rr.Code, uid)
		}
	}
	update := f.do(f.owner, http.MethodPut, f.bookPath+"/alice@example.com", buildVCard("3.0", "UID:legacy-alice", "FN:Alice Changed", "N:Alice;;;;"))
	if update.Code != http.StatusNoContent {
		t.Errorf("PUT alice@example.com with the stored UID = %d, want 204: %s", update.Code, update.Body.String())
	}
	if rr := f.do(f.owner, http.MethodGet, f.bookPath+"/alice@example.vcf", ""); !strings.Contains(rr.Body.String(), "FN:Alice Changed") {
		t.Errorf("the update through alice@example.com did not reach the stored alice@example: %d %s", rr.Code, rr.Body.String())
	}
	if rr := f.do(f.owner, http.MethodDelete, f.calendarPath+"/uid@host.example.com", ""); rr.Code != http.StatusNoContent {
		t.Errorf("DELETE uid@host.example.com of the stored uid@host.example = %d, want 204: %s", rr.Code, rr.Body.String())
	}
	if rr := f.do(f.owner, http.MethodGet, f.calendarPath+"/uid@host.example.ics", ""); rr.Code != http.StatusNotFound {
		t.Errorf("GET uid@host.example.ics after its DELETE = %d, want 404", rr.Code)
	}
	if rr := f.do(f.owner, http.MethodDelete, f.calendarPath+"/x.ics", ""); rr.Code != http.StatusNoContent {
		t.Errorf("DELETE x.ics of the stored x = %d, want 204: %s", rr.Code, rr.Body.String())
	}

	// A dotted name no stored row answers to is created as a resource of its
	// own, and answers to no other name.
	put := f.do(f.owner, http.MethodPut, f.bookPath+"/bob@example.com", buildVCard("3.0", "UID:bob", "FN:Bob", "N:Bob;;;;"))
	if put.Code != http.StatusCreated || put.Header().Get("Location") != f.bookPath+"/bob@example.com.vcf" {
		t.Fatalf("PUT bob@example.com = %d with Location %q: %s", put.Code, put.Header().Get("Location"), put.Body.String())
	}
	for _, href := range []string{f.bookPath + "/bob@example.org", f.bookPath + "/bob@example.vcf"} {
		if rr := f.do(f.owner, http.MethodGet, href, ""); rr.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", href, rr.Code)
		}
	}
}
