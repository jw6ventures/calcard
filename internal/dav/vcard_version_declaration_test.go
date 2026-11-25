package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 6350 Section 6.7.9 lets VERSION carry parameters and a group like any
// property. A card written that way has to read back in the other version, not
// answer 406 for good.
func TestVersionDeclaredWithParametersOrGroupConverts(t *testing.T) {
	for name, declaration := range map[string]string{
		"parameter": "VERSION;X-A=1:3.0",
		"group":     "item1.VERSION:3.0",
	} {
		t.Run(name, func(t *testing.T) {
			card := "BEGIN:VCARD\r\n" + declaration + "\r\nUID:u1\r\nFN:Alice\r\nN:Alice;;;;\r\nEND:VCARD\r\n"
			user := &store.User{ID: 1}
			h := addressBookServer(1, nil)
			if rr := putVCardAs(h, user, "/dav/addressbooks/5/u1.vcf", card, nil); rr.Code != http.StatusCreated {
				t.Fatalf("PUT status = %d: %s", rr.Code, rr.Body.String())
			}
			req := newDAVRequest(http.MethodGet, "/dav/addressbooks/5/u1.vcf", nil, map[string]string{"Accept": `text/vcard; version="4.0"`})
			rr := serveDirect(h.Get, user, req)
			if rr.Code != http.StatusOK {
				t.Fatalf("GET as 4.0 status = %d: %s", rr.Code, rr.Body.String())
			}
			assertBodyMentions(t, "converted card", rr.Body.String(), []string{"BEGIN:VCARD\r\nVERSION:4.0\r\n", "FN:Alice"}, []string{"VERSION:3.0", "X-A=1"})
			if strings.Count(rr.Body.String(), "VERSION") != 1 {
				t.Errorf("VERSION is declared more than once:\n%s", rr.Body.String())
			}
		})
	}
}

func TestPutRefusesCardsThatAreNotContentLines(t *testing.T) {
	user := &store.User{ID: 1}
	for name, line := range map[string]string{
		"bare text":                  "garbage",
		"space in a property name":   "X-BAD NAME:v",
		"colon-less QP continuation": "=E2=80=A6",
		"empty property name":        ":v",
	} {
		t.Run(name, func(t *testing.T) {
			card := buildVCard("3.0", "UID:u1", "FN:Alice", "N:Alice;;;;", line)
			rr := putVCardAs(addressBookServer(1, nil), user, "/dav/addressbooks/5/u1.vcf", card, nil)
			assertCardDAVPreconditionStatus(t, rr, http.StatusBadRequest, "valid-address-data")
		})
	}
}

// RFC 6350 Section 3.3 keeps the underscore out of property and group names,
// but clients write it, and refusing the card would stop a contact that
// already carries such a line from syncing; the line is stored and served as
// sent.
func TestPutAcceptsUnderscoreInPropertyAndGroupNames(t *testing.T) {
	user := &store.User{ID: 1}
	for name, line := range map[string]string{
		"property name": "X-CUSTOM_FIELD:kept",
		"group name":    "item_1.EMAIL:a@example.com",
	} {
		t.Run(name, func(t *testing.T) {
			h := addressBookServer(1, nil)
			card := buildVCard("3.0", "UID:u1", "FN:Alice", "N:Alice;;;;", line)
			if rr := putVCardAs(h, user, "/dav/addressbooks/5/u1.vcf", card, nil); rr.Code != http.StatusCreated {
				t.Fatalf("PUT status = %d: %s", rr.Code, rr.Body.String())
			}
			rr := serveDirect(h.Get, user, newDAVRequest(http.MethodGet, "/dav/addressbooks/5/u1.vcf", nil, nil))
			if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "\r\n"+line+"\r\n") {
				t.Fatalf("GET = %d, want the line %q served back:\n%s", rr.Code, line, rr.Body.String())
			}
		})
	}
}

// A card needs an FN property but not a name in it (RFC 6350 Section 6.2.1): a
// contact with only a phone number is still a contact.
func TestPutAcceptsAnEmptyFormattedName(t *testing.T) {
	user := &store.User{ID: 1}
	for name, fn := range map[string]string{"empty": "FN:", "space": "FN: "} {
		t.Run(name, func(t *testing.T) {
			card := buildVCard("4.0", "UID:u1", fn, "TEL:+15555550123")
			rr := putVCardAs(addressBookServer(1, nil), user, "/dav/addressbooks/5/u1.vcf", card, nil)
			if rr.Code != http.StatusCreated {
				t.Fatalf("PUT status = %d: %s", rr.Code, rr.Body.String())
			}
		})
	}
}

func TestEmptyFormattedNameDowngradesWithAnEmptyName(t *testing.T) {
	got, ok := convertVCardVersion(buildVCard("4.0", "UID:u1", "FN:", "TEL:+15555550123"), "3.0")
	if !ok {
		t.Fatal("a valid 4.0 card with an empty FN must still convert")
	}
	if err := validateVCardForVersion(got, "3.0"); err != nil {
		t.Fatalf("converted card is not valid 3.0: %v\n%s", err, got)
	}
	if !strings.Contains(got, "\r\nN:;;;;\r\n") {
		t.Errorf("no empty N derived:\n%s", got)
	}
}

// RFC 6350 Section 6.7.9 asks for VERSION right after BEGIN, but refusing a
// card that puts it elsewhere would lose the contact; the card is stored as
// sent and the conversion is what puts the line right.
func TestPutAcceptsVersionAwayFromBegin(t *testing.T) {
	card := "BEGIN:VCARD\r\nUID:u1\r\nFN:Alice\r\nN:Alice;;;;\r\nVERSION:4.0\r\nEND:VCARD\r\n"
	rr := putVCardAs(addressBookServer(1, nil), &store.User{ID: 1}, "/dav/addressbooks/5/u1.vcf", card, nil)
	if rr.Code != http.StatusCreated {
		t.Fatalf("PUT status = %d: %s", rr.Code, rr.Body.String())
	}
}
