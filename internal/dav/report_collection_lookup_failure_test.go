package dav

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

var errTransientLookup = errors.New("transient store failure")

// flakyCalendarListRepo fails the next fail ListAccessible calls, the read
// a calendar slug or name is resolved by; a negative fail fails every call.
// Calendars named by id are read through GetAccessible, which keeps working.
type flakyCalendarListRepo struct {
	*fakeCalendarRepo
	fail int
}

func (r *flakyCalendarListRepo) ListAccessible(ctx context.Context, userID int64) ([]store.CalendarAccess, error) {
	if r.fail != 0 {
		r.fail--
		return nil, errTransientLookup
	}
	return r.fakeCalendarRepo.ListAccessible(ctx, userID)
}

// flakyAddressBookListRepo fails the next fail ListByUser calls, the read an
// address book name is resolved by; a negative fail fails every call.
type flakyAddressBookListRepo struct {
	*fakeAddressBookRepo
	fail int
}

func (r *flakyAddressBookListRepo) ListByUser(ctx context.Context, userID int64) ([]store.AddressBook, error) {
	if r.fail != 0 {
		r.fail--
		return nil, errTransientLookup
	}
	return r.fakeAddressBookRepo.ListByUser(ctx, userID)
}

// lookupFailureServer is legacyNameServer -- calendar 1 with slug "work",
// address book 5 named "Contacts", legacy members x and alice@example -- with
// a plain member in each collection, and the collection name lookups failing
// as calendarFails and bookFails say.
func lookupFailureServer(calendarFails, bookFails int) (*DavServer, *store.User) {
	h, user := legacyNameServer()
	h.store.Events.(*fakeEventRepo).events["1:plain"] = &store.Event{ID: 3, CalendarID: 1, UID: "plain", ResourceName: "plain", RawICAL: buildCalendarObject(buildVEvent("plain")), ETag: "p"}
	h.store.Contacts.(*fakeContactRepo).contacts["5:plain"] = &store.Contact{ID: 3, AddressBookID: 5, UID: "plain", ResourceName: "plain", RawVCard: buildVCard("3.0", "UID:plain", "FN:Plain"), ETag: "p"}
	h.store.Calendars = &flakyCalendarListRepo{fakeCalendarRepo: h.store.Calendars.(*fakeCalendarRepo), fail: calendarFails}
	h.store.AddressBooks = &flakyAddressBookListRepo{fakeAddressBookRepo: h.store.AddressBooks.(*fakeAddressBookRepo), fail: bookFails}
	return h, user
}

func singleHrefMultiget(report, href string) string {
	if report == "calendar-multiget" {
		return `<?xml version="1.0" encoding="utf-8"?><C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop><D:href>` + href + `</D:href></C:calendar-multiget>`
	}
	return `<?xml version="1.0" encoding="utf-8"?><card:addressbook-multiget xmlns:D="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/></D:prop><D:href>` + href + `</D:href></card:addressbook-multiget>`
}

// memberStatusCode is the status a multistatus gives href: the response's own
// status, or that of its first propstat.
func memberStatusCode(t *testing.T, rr *httptest.ResponseRecorder, href string) string {
	t.Helper()
	for _, resp := range decodeMultistatus(t, rr).Responses {
		for _, got := range resp.Hrefs {
			if got != href {
				continue
			}
			if resp.Status != "" || len(resp.Propstats) == 0 {
				return resp.Status
			}
			return resp.Propstats[0].Status
		}
	}
	t.Fatalf("no response for %s: %s", href, rr.Body.String())
	return ""
}

// A multiget href may name its collection by slug or name, which is resolved
// by reading the user's collections. A failed read is the server's failure,
// answered 5xx, not a member the client is told is missing (RFC 4791 §7.9 and
// RFC 6352 §8.7 reserve the member 404 for a resource that does not exist);
// the same href answers 200 when the read works, and an href whose collection
// exists nowhere still answers its member 404.
func TestMultigetCollectionLookupFailureIsAServerFailure(t *testing.T) {
	for _, tc := range []struct {
		name, report, requestURI, href, missingHref string
		server                                      func(fails int) (*DavServer, *store.User)
	}{
		{
			name: "calendar", report: "calendar-multiget", requestURI: "/dav/calendars/1/",
			href: "/dav/calendars/work/plain.ics", missingHref: "/dav/calendars/nowhere/plain.ics",
			server: func(fails int) (*DavServer, *store.User) { return lookupFailureServer(fails, 0) },
		},
		{
			name: "address book", report: "addressbook-multiget", requestURI: "/dav/addressbooks/5/",
			href: "/dav/addressbooks/Contacts/plain.vcf", missingHref: "/dav/addressbooks/Nowhere/plain.vcf",
			server: func(fails int) (*DavServer, *store.User) { return lookupFailureServer(0, fails) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, user := tc.server(-1)
			if rr := serveAsUser(t, h, user, "REPORT", tc.requestURI, singleHrefMultiget(tc.report, tc.href), "0"); rr.Code != http.StatusInternalServerError {
				t.Fatalf("multiget with a failed collection lookup = %d, want 500: %s", rr.Code, rr.Body.String())
			}

			h, user = tc.server(0)
			rr := serveAsUser(t, h, user, "REPORT", tc.requestURI, singleHrefMultiget(tc.report, tc.href), "0")
			if got := memberStatusCode(t, rr, tc.href); got != "HTTP/1.1 200 OK" {
				t.Fatalf("member status = %q, want 200", got)
			}
			rr = serveAsUser(t, h, user, "REPORT", tc.requestURI, singleHrefMultiget(tc.report, tc.missingHref), "0")
			if got := memberStatusCode(t, rr, tc.missingHref); got != httpStatusNotFound {
				t.Fatalf("member in a missing collection = %q, want 404", got)
			}
		})
	}
}

// The dispatcher resolves the member a Request-URI names before any handler
// runs. A failed collection lookup there is answered as the server's failure:
// leaving the member unresolved would have the handler read a legacy member's
// URL as the wrong name and answer the client a 4xx for it.
func TestRequestURICollectionLookupFailureIsAServerFailure(t *testing.T) {
	for _, tc := range []struct {
		name, report, target string
		calendarFails        int
		bookFails            int
	}{
		{name: "calendar", report: "calendar-multiget", target: "/dav/calendars/work/x.txt", calendarFails: 1},
		{name: "address book", report: "addressbook-multiget", target: "/dav/addressbooks/Contacts/alice@example.com", bookFails: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, user := lookupFailureServer(tc.calendarFails, tc.bookFails)
			if rr := serveAsUser(t, h, user, "REPORT", tc.target, singleHrefMultiget(tc.report, tc.target), "0"); rr.Code != http.StatusInternalServerError {
				t.Fatalf("REPORT after one failed collection lookup = %d, want 500: %s", rr.Code, rr.Body.String())
			}

			h, user = lookupFailureServer(0, 0)
			rr := serveAsUser(t, h, user, "REPORT", tc.target, singleHrefMultiget(tc.report, tc.target), "0")
			if got := memberStatusCode(t, rr, tc.target); got != "HTTP/1.1 200 OK" {
				t.Fatalf("legacy member status = %q, want 200", got)
			}
		})
	}
}

// resolvePrimaryMemberName leaves a collection that does not exist to the
// handler, which answers it 404, and returns a failed lookup.
func TestResolvePrimaryMemberNameSeparatesMissingFromFailed(t *testing.T) {
	for _, tc := range []struct {
		target  string
		fails   int
		wantErr error
	}{
		{target: "/dav/calendars/nowhere/x.txt"},
		{target: "/dav/calendars/work/x.txt", fails: 1, wantErr: errTransientLookup},
	} {
		h, user := lookupFailureServer(tc.fails, 0)
		req := httptest.NewRequest("REPORT", tc.target, nil)
		req = ensureRequestCaches(req.WithContext(auth.WithUser(req.Context(), user)))
		if err := h.resolvePrimaryMemberName(req); !errors.Is(err, tc.wantErr) || (tc.wantErr == nil && err != nil) {
			t.Errorf("%s: resolvePrimaryMemberName = %v, want %v", tc.target, err, tc.wantErr)
		}
	}
}
