package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 4918 §9.7.2 lets a server refuse a PUT to an existing collection with
// 405, and RFC 9110 §15.5.6 makes that 405 carry the Allow header OPTIONS
// gives the same resource. Nothing is created either way.
func TestPutToACollectionIsMethodNotAllowed(t *testing.T) {
	calendarBody := buildCalendarObject(buildVEvent("collection-put"))
	cardBody := buildVCard("3.0", "UID:collection-put", "FN:Collection")
	tests := []struct {
		name, target, body string
	}{
		{"calendar collection", "/dav/calendars/1/", calendarBody},
		{"calendar home", "/dav/calendars/", calendarBody},
		{"address book collection", "/dav/addressbooks/5/", cardBody},
		{"address book home", "/dav/addressbooks/", cardBody},
		{"card named directly beneath the address book home", "/dav/addressbooks/foo.vcf", cardBody},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, events := writableCalendarServer()
			contacts := &fakeContactRepo{contacts: map[string]*store.Contact{}}
			h.store.Contacts = contacts
			h.store.AddressBooks = addressBookServer(0, nil).store.AddressBooks
			rr := serve(h, &store.User{ID: 1}, newDAVRequest(http.MethodPut, tt.target,
				strings.NewReader(tt.body), nil))
			if rr.Code != http.StatusMethodNotAllowed {
				t.Fatalf("PUT %s = %d, want 405; body: %s", tt.target, rr.Code, rr.Body.String())
			}
			options := serve(h, &store.User{ID: 1}, newDAVRequest(http.MethodOptions, tt.target, nil, nil))
			if got, want := rr.Header().Get("Allow"), options.Header().Get("Allow"); got != want || got == "" {
				t.Errorf("Allow = %q, want %q as OPTIONS answers", got, want)
			}
			if len(events.events) != 0 || len(contacts.contacts) != 0 {
				t.Fatal("PUT to a collection stored a member")
			}
		})
	}
}
