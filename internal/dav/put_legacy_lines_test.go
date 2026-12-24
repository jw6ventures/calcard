package dav

import (
	"fmt"
	"net/http"
	"strings"
	"testing"

	jw6_utils "github.com/jw6ventures/jw6-go-utils"

	"github.com/jw6ventures/calcard/internal/logging"
	"github.com/jw6ventures/calcard/internal/store"
)

// legacyLine names a property as 1.2.x stored it and RFC 6350 Section 3.3 does
// not allow.
const legacyLine = "X-messaging/aim-All:joe"

func legacyCard(uid, fn string, lines ...string) string {
	return buildVCard("3.0", append([]string{"UID:" + uid, "FN:" + fn, "N:Old;;;;"}, lines...)...)
}

// A client writes back the lines of a card it did not change, so a PUT may
// hold a line outside the content-line grammar when the stored card does. Any
// other such line is refused, and the log names it without its value, since
// the response's precondition element cannot.
func TestPostgres_DAVPutKeepsOnlyTheLegacyLinesTheStoredCardHolds(t *testing.T) {
	const warning = `property name "X-messaging/aim-All"`
	for _, tt := range []struct {
		name        string
		stored      string
		submitted   string
		wantStatus  int
		wantWarning string
	}{
		{name: "FN edit", stored: legacyCard("u", "Old", legacyLine), submitted: legacyCard("u", "New", legacyLine), wantStatus: http.StatusNoContent},
		{name: "line folded and moved", stored: legacyCard("u", "Old", legacyLine), submitted: legacyCard("u", "New", "NOTE:n", "X-messaging/\r\n aim-All:joe"), wantStatus: http.StatusNoContent},
		{name: "line removed", stored: legacyCard("u", "Old", legacyLine), submitted: legacyCard("u", "New"), wantStatus: http.StatusNoContent},
		{name: "value changed", stored: legacyCard("u", "Old", legacyLine), submitted: legacyCard("u", "New", "X-messaging/aim-All:secret"), wantStatus: http.StatusBadRequest, wantWarning: warning},
		{name: "line repeated", stored: legacyCard("u", "Old", legacyLine), submitted: legacyCard("u", "New", legacyLine, legacyLine), wantStatus: http.StatusBadRequest, wantWarning: "unfolded line 7, " + warning},
		{name: "line added to a clean card", stored: legacyCard("u", "Old"), submitted: legacyCard("u", "New", legacyLine), wantStatus: http.StatusBadRequest, wantWarning: warning},
		{name: "new card", submitted: legacyCard("u", "New", legacyLine), wantStatus: http.StatusBadRequest, wantWarning: "unfolded line 6, " + warning},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdentityFixture(t)
			recorder := &levelRecorder{}
			f.handler.log = logging.New(recorder, logClass)
			if tt.stored != "" {
				f.seedContact("u", tt.stored)
			}

			rr := f.do(f.owner, http.MethodPut, f.bookPath+"/u.vcf", tt.submitted)

			wantCard := tt.submitted
			if tt.wantStatus == http.StatusBadRequest {
				wantCard = tt.stored
				assertErrorConditions(t, rr, http.StatusBadRequest, qn(nsCardDAV, "valid-address-data"))
				if !recorder.logged(jw6_utils.Warn, tt.wantWarning) {
					t.Errorf("logged %q, want a warning holding %q", recorder.messages, tt.wantWarning)
				}
				if logged := fmt.Sprint(recorder.messages); strings.Contains(logged, "joe") || strings.Contains(logged, "secret") {
					t.Errorf("logged %q, want no property value", logged)
				}
			} else if rr.Code != tt.wantStatus {
				t.Fatalf("PUT = %d, want %d: %s", rr.Code, tt.wantStatus, rr.Body.String())
			}
			f.requireCard("u", wantCard)
		})
	}
}

// A client edits the card in the version it reads, and the conversion to that
// version may respell a legacy line's parameters.
func TestPostgres_DAVPutKeepsLegacyLinesAsTheConversionServedThem(t *testing.T) {
	for _, tt := range []struct {
		name, storedVersion, readVersion, line, served string
	}{
		{"lower-case parameter read as 4.0", "3.0", "4.0", "X-messaging/aim;type=home:joe", "X-messaging/aim;TYPE=home:joe"},
		{"bare parameter read as 4.0", "3.0", "4.0", "X-messaging/aim;HOME:joe", "X-messaging/aim;TYPE=HOME:joe"},
		{"preference read as 3.0", "4.0", "3.0", "X-messaging/aim;PREF=1:joe", "X-messaging/aim;TYPE=PREF:joe"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newIdentityFixture(t)
			stored := buildVCard(tt.storedVersion, "UID:u", "FN:Old", "N:Old;;;;", tt.line)
			f.seedContact("u", stored)
			target := f.bookPath + "/u.vcf"
			read := f.do(f.owner, http.MethodGet, target, "", "Accept", "text/vcard; version="+tt.readVersion)
			card := read.Body.String()
			if read.Code != http.StatusOK || !strings.Contains(card, "VERSION:"+tt.readVersion+"\r\n") || !strings.Contains(card, tt.served+"\r\n") {
				t.Fatalf("GET = %d, want version %s holding %q: %s", read.Code, tt.readVersion, tt.served, card)
			}
			edited := strings.Replace(card, "FN:Old", "FN:New", 1)

			for name, refused := range map[string]string{
				"changed value":       strings.Replace(edited, ":joe\r\n", ":ann\r\n", 1),
				"repeated line":       strings.Replace(edited, tt.served, tt.served+"\r\n"+tt.served, 1),
				"stored form as well": strings.Replace(edited, tt.served, tt.served+"\r\n"+tt.line, 1),
			} {
				if rr := f.do(f.owner, http.MethodPut, target, refused); rr.Code != http.StatusBadRequest {
					t.Fatalf("PUT with %s = %d, want 400: %s", name, rr.Code, rr.Body.String())
				}
				f.requireCard("u", stored)
			}

			if rr := f.do(f.owner, http.MethodPut, target, edited); rr.Code != http.StatusNoContent {
				t.Fatalf("PUT of the card as served = %d, want 204: %s", rr.Code, rr.Body.String())
			}
			f.requireCard("u", edited)
		})
	}
}

// Accepting a line because the stored card holds it would let a principal that
// may write the contact but not read it test guesses at its content.
func TestPostgres_DAVPutDoesNotConfirmLegacyLinesToAWriteOnlyPrincipal(t *testing.T) {
	f := newIdentityFixture(t)
	stored := legacyCard("u", "Old", legacyLine)
	f.seedContact("u", stored)
	target := f.bookPath + "/u.vcf"

	f.setACL(f.bookPath+"/", identityACE(f.shareeHref, true, "write-content"))
	rr := f.do(f.sharee, http.MethodPut, target, legacyCard("u", "New", legacyLine))
	assertErrorConditions(t, rr, http.StatusBadRequest, qn(nsCardDAV, "valid-address-data"))
	f.requireCard("u", stored)

	f.setACL(f.bookPath+"/", identityACE(f.shareeHref, true, "read", "write-content"))
	edited := legacyCard("u", "New", legacyLine)
	if rr := f.do(f.sharee, http.MethodPut, target, edited); rr.Code != http.StatusNoContent {
		t.Fatalf("PUT by a sharee that may read = %d, want 204: %s", rr.Code, rr.Body.String())
	}
	f.requireCard("u", edited)
}

// A write that lost a race is judged against the card it would now replace.
func TestContactPutRetryRechecksLegacyLines(t *testing.T) {
	for _, tt := range []struct {
		name   string
		change func(map[string]*store.Contact)
	}{
		{name: "line removed meanwhile", change: func(contacts map[string]*store.Contact) {
			contacts["1:c"] = &store.Contact{ID: 1, AddressBookID: 1, UID: "c", ResourceName: "c", RawVCard: legacyCard("c", "Other"), ETag: "changed"}
		}},
		{name: "contact deleted meanwhile", change: func(contacts map[string]*store.Contact) { delete(contacts, "1:c") }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			contacts := &fakeContactRepo{contacts: map[string]*store.Contact{
				"1:c": {ID: 1, AddressBookID: 1, UID: "c", ResourceName: "c", RawVCard: legacyCard("c", "Old", legacyLine), ETag: "original"},
			}}
			backend := &changingContactWriter{change: func() { tt.change(contacts.contacts) }}
			h := NewDavServer(Options{Store: &store.Store{
				AddressBooks:   &fakeAddressBookRepo{books: map[int64]*store.AddressBook{1: {ID: 1, UserID: 1, Name: "Contacts"}}},
				Contacts:       contacts,
				ContactObjects: backend,
			}})

			rr := putResource(h, &store.User{ID: 1}, "/dav/addressbooks/1/c.vcf", legacyCard("c", "New", legacyLine), nil)

			assertErrorConditions(t, rr, http.StatusBadRequest, qn(nsCardDAV, "valid-address-data"))
			if backend.calls != 1 {
				t.Errorf("write attempts = %d, want 1", backend.calls)
			}
		})
	}
}

func TestContactPutAnswersAFailedLegacyLineLookupAsTheServers(t *testing.T) {
	contacts := &fakeContactRepo{
		contacts: map[string]*store.Contact{
			"1:c": {ID: 1, AddressBookID: 1, UID: "c", ResourceName: "c", RawVCard: legacyCard("c", "Old", legacyLine), ETag: "original"},
		},
		getByResourceNameErr: fmt.Errorf("read failed"),
	}
	writer := &recordingContactObjectWriter{}
	h := NewDavServer(Options{Store: &store.Store{
		AddressBooks:   &fakeAddressBookRepo{books: map[int64]*store.AddressBook{1: {ID: 1, UserID: 1, Name: "Contacts"}}},
		Contacts:       contacts,
		ContactObjects: writer,
	}})

	rr := putResource(h, &store.User{ID: 1}, "/dav/addressbooks/1/c.vcf", legacyCard("c", "New", legacyLine), nil)

	if rr.Code != http.StatusInternalServerError || len(writer.writes) != 0 {
		t.Fatalf("PUT = %d with %d writes, want 500 and none: %s", rr.Code, len(writer.writes), rr.Body.String())
	}
}

// seedContact stores card as a release that did not check it would have.
func (f *identityFixture) seedContact(uid, card string) {
	f.t.Helper()
	if _, err := f.database.Contacts.Upsert(f.t.Context(), store.Contact{
		AddressBookID: f.addressBook, UID: uid, ResourceName: uid, RawVCard: card, ETag: "seeded-" + uid,
	}); err != nil {
		f.t.Fatalf("seed contact: %v", err)
	}
}

// requireCard checks the card stored under uid; "" stands for no contact.
func (f *identityFixture) requireCard(uid, want string) {
	f.t.Helper()
	contact, err := f.database.Contacts.GetByUID(f.t.Context(), f.addressBook, uid)
	if err != nil {
		f.t.Fatalf("load contact: %v", err)
	}
	got := ""
	if contact != nil {
		got = contact.RawVCard
	}
	if got != want {
		f.t.Errorf("stored card = %q, want %q", got, want)
	}
}
