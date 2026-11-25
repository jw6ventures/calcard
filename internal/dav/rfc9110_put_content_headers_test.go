package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 9110 §14.5 has a server that does not support partial PUT answer one
// carrying Content-Range with 400 rather than store the partial body as the
// whole resource, and §8.4 answers a content coding the server does not
// support with 415, naming in Accept-Encoding the one it does (RFC 7694 §3).
// Neither is CALDAV:valid-calendar-data or CARDDAV:valid-address-data, which
// would misdiagnose a body the server never decoded.
func TestPutRefusesBodiesThatAreNotTheWholeRepresentation(t *testing.T) {
	targets := []struct {
		name, target, contentType, body string
	}{
		{"calendar object", "/dav/calendars/1/whole.ics", "text/calendar", buildCalendarObject(buildVEvent("whole"))},
		{"address object", "/dav/addressbooks/5/whole.vcf", "text/vcard", buildVCard("3.0", "UID:whole", "FN:Whole")},
	}
	headers := []struct {
		name, header, value string
		status              int
	}{
		{"Content-Range", "Content-Range", "bytes 0-99/500", http.StatusBadRequest},
		{"gzip coding", "Content-Encoding", "gzip", http.StatusUnsupportedMediaType},
		{"coding list", "Content-Encoding", "identity, br", http.StatusUnsupportedMediaType},
	}
	for _, target := range targets {
		for _, header := range headers {
			t.Run(target.name+"/"+header.name, func(t *testing.T) {
				h, events := writableCalendarServer()
				contacts := &fakeContactRepo{contacts: map[string]*store.Contact{}}
				h.store.Contacts = contacts
				h.store.AddressBooks = addressBookServer(0, nil).store.AddressBooks
				rr := serveDirect(h.Put, &store.User{ID: 1}, newDAVRequest(http.MethodPut, target.target,
					strings.NewReader(target.body), map[string]string{"Content-Type": target.contentType, header.header: header.value}))
				if rr.Code != header.status {
					t.Fatalf("PUT with %s: %s = %d, want %d; body: %s", header.header, header.value, rr.Code, header.status, rr.Body.String())
				}
				if header.status == http.StatusUnsupportedMediaType && rr.Header().Get("Accept-Encoding") != "identity" {
					t.Errorf("Accept-Encoding = %q, want identity", rr.Header().Get("Accept-Encoding"))
				}
				if len(events.events) != 0 || len(contacts.contacts) != 0 {
					t.Fatal("refused PUT stored a member")
				}
			})
		}
	}
}

// An identity coding is the representation itself, so it is stored as any
// other PUT is.
func TestPutAcceptsTheIdentityCoding(t *testing.T) {
	h, events := writableCalendarServer()
	rr := serveDirect(h.Put, &store.User{ID: 1}, newDAVRequest(http.MethodPut, "/dav/calendars/1/identity.ics",
		strings.NewReader(buildCalendarObject(buildVEvent("identity"))),
		map[string]string{"Content-Type": "text/calendar", "Content-Encoding": "identity"}))
	if rr.Code != http.StatusCreated || len(events.events) != 1 {
		t.Fatalf("PUT with Content-Encoding: identity = %d; body: %s", rr.Code, rr.Body.String())
	}
}
