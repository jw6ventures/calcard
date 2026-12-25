package dav

import (
	"encoding/xml"
	"maps"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

func mkcolBody(content string) string {
	return `<?xml version="1.0" encoding="utf-8"?><D:mkcol xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav" xmlns:CAL="urn:ietf:params:xml:ns:caldav" xmlns:X="urn:x">` + content + `</D:mkcol>`
}

func mkcolSetBody(props string) string {
	return mkcolBody(`<D:set><D:prop>` + props + `</D:prop></D:set>`)
}

func serveMkcol(body string) (*fakeAddressBookRepo, int, func(t *testing.T) (map[xml.Name]string, []byte)) {
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{}}
	h := NewDavServer(Options{Store: &store.Store{AddressBooks: books, Locks: &fakeLockRepo{}, ACLEntries: &fakeACLRepo{}}})
	rr := serveDirectAs(h, &store.User{ID: 1}, "MKCOL", "/dav/addressbooks/new/", "", body)
	return books, rr.Code, func(t *testing.T) (map[xml.Name]string, []byte) {
		return mkcolResponseStatuses(t, rr), rr.Body.Bytes()
	}
}

const addressBookType = `<D:resourcetype><D:collection/><C:addressbook/></D:resourcetype>`

// RFC 5689 §3: a property the server cannot set fails the whole request with a
// DAV:mkcol-response naming it, the properties that would have been set are
// answered 424, and no collection is created.
func TestExtendedMkcolRefusesWhatItCannotSet(t *testing.T) {
	const forbidden, dependent = httpStatusForbidden, httpStatusFailedDependency
	resourceType, displayName := davQN("resourcetype"), davQN("displayname")
	tests := []struct {
		name, body string
		want       map[xml.Name]string
		condition  xml.Name
	}{
		{"a dead property", mkcolSetBody(addressBookType + `<X:note>n</X:note>`),
			map[xml.Name]string{qn("urn:x", "note"): forbidden, resourceType: dependent}, xml.Name{}},
		{"a live property of calendars", mkcolSetBody(addressBookType + `<CAL:calendar-description>d</CAL:calendar-description>`),
			map[xml.Name]string{calQN("calendar-description"): forbidden, resourceType: dependent}, xml.Name{}},
		{"a protected property", mkcolSetBody(addressBookType + `<D:getetag>"x"</D:getetag><D:displayname>Friends</D:displayname>`),
			map[xml.Name]string{davQN("getetag"): forbidden, resourceType: dependent, displayName: dependent}, davQN("cannot-modify-protected-property")},
		{"a displayname holding an element", mkcolSetBody(addressBookType + `<D:displayname>Fr<X:b/>iends</D:displayname>`),
			map[xml.Name]string{displayName: forbidden, resourceType: dependent}, xml.Name{}},
		{"a calendar resource type", mkcolSetBody(`<D:resourcetype><D:collection/><CAL:calendar/></D:resourcetype><D:displayname>Work</D:displayname>`),
			map[xml.Name]string{resourceType: forbidden, displayName: dependent}, davQN("valid-resourcetype")},
		{"an unknown resource type", mkcolSetBody(`<D:resourcetype><D:collection/><X:special/></D:resourcetype>`),
			map[xml.Name]string{resourceType: forbidden}, davQN("valid-resourcetype")},
		{"a resource type without DAV:collection", mkcolSetBody(`<D:resourcetype><C:addressbook/></D:resourcetype>`),
			map[xml.Name]string{resourceType: forbidden}, davQN("valid-resourcetype")},
		{"a property of a second DAV:set", mkcolBody(`<D:set><D:prop>` + addressBookType + `</D:prop></D:set><D:set><D:prop><X:note/></D:prop></D:set>`),
			map[xml.Name]string{qn("urn:x", "note"): forbidden, resourceType: dependent}, xml.Name{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			books, status, answer := serveMkcol(tc.body)
			if status != http.StatusForbidden {
				t.Fatalf("MKCOL = %d, want 403", status)
			}
			statuses, body := answer(t)
			if !maps.Equal(statuses, tc.want) {
				t.Errorf("statuses = %v, want %v", statuses, tc.want)
			}
			root, err := parseRootElement(body, davQN("mkcol-response"))
			if err != nil {
				t.Fatal(err)
			}
			var conditions []xml.Name
			for _, propstat := range root.Children {
				for _, child := range propstat.Children {
					if child.Name == davQN("error") {
						conditions = append(conditions, child.childNames()...)
					}
				}
			}
			var want []xml.Name
			if tc.condition != (xml.Name{}) {
				want = []xml.Name{tc.condition}
			}
			if qnList(conditions) != qnList(want) {
				t.Errorf("conditions = %s, want %s", qnList(conditions), qnList(want))
			}
			if len(books.books) != 0 {
				t.Errorf("books = %v, want none created", books.books)
			}
		})
	}
}

// RFC 4918 §9.3 answers 415 for a body MKCOL does not understand, which RFC
// 5689 §3 leaves every root element but DAV:mkcol; a DAV:mkcol outside its own
// grammar is malformed, and one past the limits on property values is answered
// 507 as for the other methods that set properties.
func TestExtendedMkcolRefusesABodyThatIsNoMkcol(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"a MKCALENDAR body", `<C:mkcalendar xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:D="DAV:"><D:set><D:prop><D:displayname>x</D:displayname></D:prop></D:set></C:mkcalendar>`, http.StatusUnsupportedMediaType},
		{"mkcol in no namespace", `<mkcol/>`, http.StatusUnsupportedMediaType},
		{"malformed XML", `<D:mkcol xmlns:D="DAV:"><D:set>`, http.StatusBadRequest},
		{"a DAV:remove", mkcolBody(`<D:remove><D:prop><D:displayname/></D:prop></D:remove>`), http.StatusBadRequest},
		{"a DAV:set without DAV:prop", mkcolBody(`<D:set/>`), http.StatusBadRequest},
		{"an empty DAV:prop", mkcolSetBody(""), http.StatusBadRequest},
		{"values past the namespace limits", mkcolSetBody(addressBookType + `<D:displayname><a xmlns="urn:` + strings.Repeat("n", maxXMLNamespaceBytes) + `"/></D:displayname>`), http.StatusInsufficientStorage},
		{"text beside a DAV:set", mkcolBody(`junk<D:set><D:prop>` + addressBookType + `</D:prop></D:set>`), http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			books, status, _ := serveMkcol(tc.body)
			if status != tc.status || len(books.books) != 0 {
				t.Fatalf("MKCOL = %d with %d books created, want %d and none", status, len(books.books), tc.status)
			}
		})
	}
}

// What the server does set, it sets from every DAV:set in document order (RFC
// 5689 §3), ignoring the extension elements beside them (RFC 4918 §17).
func TestExtendedMkcolSetsWhatItSupports(t *testing.T) {
	for _, tc := range []struct {
		name, body               string
		displayName, description string
	}{
		{"every supported property", mkcolSetBody(addressBookType + `<D:displayname>Friends</D:displayname><C:addressbook-description>d</C:addressbook-description>`), "Friends", "d"},
		{"several sets", mkcolBody("\n" + `<X:hint>text<D:set/></X:hint> <D:set><D:prop>` + addressBookType + `<D:displayname>One</D:displayname></D:prop></D:set><D:set><D:prop><D:displayname>Two</D:displayname></D:prop></D:set>`), "Two", ""},
		{"a plain collection type", mkcolSetBody(`<D:resourcetype><D:collection/></D:resourcetype>`), "", ""},
		{"no set", mkcolBody(""), "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			books, status, _ := serveMkcol(tc.body)
			if status != http.StatusCreated || len(books.books) != 1 {
				t.Fatalf("MKCOL = %d with %d books, want 201 and one", status, len(books.books))
			}
			for _, book := range books.books {
				if got := stringValue(book.DisplayName); got != tc.displayName {
					t.Errorf("displayname = %q, want %q", got, tc.displayName)
				}
				if got := stringValue(book.Description); got != tc.description {
					t.Errorf("description = %q, want %q", got, tc.description)
				}
			}
		})
	}
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
