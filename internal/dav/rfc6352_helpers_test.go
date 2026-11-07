package dav

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

func newAddressBookPutRequest(path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(http.MethodPut, path, body)
	req.Header.Set("Content-Type", "text/vcard")
	return req
}

// putVCardAs PUTs card as text/vcard to target as user, with header added.
func putVCardAs(h *DavServer, user *store.User, target, card string, header map[string]string) *httptest.ResponseRecorder {
	req := newAddressBookPutRequest(target, strings.NewReader(card))
	for name, value := range header {
		req.Header.Set(name, value)
	}
	return serveDirect(h.Put, user, req)
}

// mustPutCreated PUTs card to a new resource as user, stops the test unless
// the server created it, and returns the ETag the server answered with.
func mustPutCreated(t *testing.T, h *DavServer, user *store.User, target, card string, header map[string]string) string {
	t.Helper()
	rr := putVCardAs(h, user, target, card, header)
	if rr.Code != http.StatusCreated {
		t.Fatalf("initial PUT should succeed, got %d", rr.Code)
	}
	return rr.Header().Get("ETag")
}

// addressBookServer serves user 1's address book 5 ("Contacts") with the given
// CTag, holding contacts (nil for none).
func addressBookServer(ctag int64, contacts map[string]*store.Contact) *DavServer {
	if contacts == nil {
		contacts = map[string]*store.Contact{}
	}
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		5: {ID: 5, UserID: 1, Name: "Contacts", UpdatedAt: store.Now(), CTag: ctag},
	}}
	return &DavServer{store: &store.Store{AddressBooks: books, Contacts: &fakeContactRepo{contacts: contacts}}}
}

const (
	queryCollection           = "/dav/addressbooks/5/"
	getetagProp               = `<D:prop><D:getetag/></D:prop>`
	getetagAndAddressDataProp = `<D:prop><D:getetag/><card:address-data/></D:prop>`
	anyFNFilter               = `<card:filter><card:prop-filter name="FN"/></card:filter>`
)

// addressbookQuery wraps the request elements of an RFC 6352 §8.6
// addressbook-query REPORT body.
func addressbookQuery(elements ...string) string {
	return `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
` + strings.Join(elements, "\n") + `
</card:addressbook-query>`
}

// propTextMatchQuery asks for DAV:getetag of the address objects whose prop
// property satisfies one text-match carrying textMatchAttrs.
func propTextMatchQuery(prop, textMatchAttrs, value string) string {
	return addressbookQuery(getetagProp, fmt.Sprintf(
		`<card:filter><card:prop-filter name="%s"><card:text-match %s>%s</card:text-match></card:prop-filter></card:filter>`,
		prop, textMatchAttrs, value))
}

// uidEqualsFilter selects the one address object whose UID is uid.
func uidEqualsFilter(uid string) string {
	return fmt.Sprintf(
		`<card:filter><card:prop-filter name="UID"><card:text-match collation="i;unicode-casemap" match-type="equals">%s</card:text-match></card:prop-filter></card:filter>`,
		uid)
}

// cardDAVPropfindBody requests the given property elements.
func cardDAVPropfindBody(props ...string) string {
	return `<?xml version="1.0" encoding="utf-8"?>
<d:propfind xmlns:d="DAV:" xmlns:card="urn:ietf:params:xml:ns:carddav">
  <d:prop>
    ` + strings.Join(props, "\n    ") + `
  </d:prop>
</d:propfind>`
}

// multigetBody builds an addressbook-multiget request with the given elements
// before the DAV:href list.
func multigetBody(preamble string, hrefs ...string) string {
	var b strings.Builder
	b.WriteString(`<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
`)
	if preamble != "" {
		b.WriteString(preamble)
		b.WriteString("\n")
	}
	for _, href := range hrefs {
		b.WriteString("  <D:href>" + href + "</D:href>\n")
	}
	b.WriteString(`</card:addressbook-multiget>`)
	return b.String()
}

func buildVCard(version string, lines ...string) string {
	var b strings.Builder
	b.WriteString("BEGIN:VCARD\r\n")
	b.WriteString("VERSION:")
	b.WriteString(version)
	b.WriteString("\r\n")
	for _, line := range lines {
		b.WriteString(line)
		b.WriteString("\r\n")
	}
	b.WriteString("END:VCARD\r\n")
	return b.String()
}

func assertCardDAVErrorBody(t *testing.T, body, expected string) {
	t.Helper()
	if !strings.Contains(body, expected) {
		t.Errorf("Expected CardDAV error body to include %q, got: %s", expected, body)
	}
}

func assertCardDAVPreconditionStatus(t *testing.T, rr *httptest.ResponseRecorder, expectedStatus int, expectedPrecondition string) {
	t.Helper()
	if rr.Code != expectedStatus {
		t.Fatalf("expected status %d with %s precondition, got %d: %s", expectedStatus, expectedPrecondition, rr.Code, rr.Body.String())
	}
	assertCardDAVErrorBody(t, rr.Body.String(), expectedPrecondition)
}

// propstatHasStatus and extractPropInt probe response XML with regular
// expressions and match element names without their namespaces; the
// namespace-aware helpers in dav_xml_assert_test.go do not.
func propstatHasStatus(body, prop string, statusCode int) bool {
	pattern := fmt.Sprintf(`(?s)<[^>]*propstat[^>]*>.*?<[^>]*%s[^>]*>.*?<[^>]*status[^>]*>HTTP/1.1 %d`,
		regexp.QuoteMeta(prop), statusCode)
	re := regexp.MustCompile(pattern)
	return re.MatchString(body)
}

func extractPropInt(body, prop string) (int, bool) {
	pattern := fmt.Sprintf(`(?s)<[^>]*%s[^>]*>\s*([0-9]+)\s*<`, regexp.QuoteMeta(prop))
	re := regexp.MustCompile(pattern)
	match := re.FindStringSubmatch(body)
	if len(match) < 2 {
		return 0, false
	}
	value, err := strconv.Atoi(match[1])
	if err != nil {
		return 0, false
	}
	return value, true
}
