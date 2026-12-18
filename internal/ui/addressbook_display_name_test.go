package ui

import (
	"context"
	"net/http"
	"net/http/httptest"
	"regexp"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/dav"
	"github.com/jw6ventures/calcard/internal/store"
)

// recentContactRepo is fakeContactRepo reporting recent as the user's most
// recently changed contacts.
type recentContactRepo struct {
	*fakeContactRepo
	recent []store.Contact
}

func (r *recentContactRepo) ListRecentByUser(ctx context.Context, userID int64, limit int) ([]store.Contact, error) {
	return r.recent, nil
}

// An address book a CardDAV client created at /<uuid>/ with the display name
// "Family" is shown as Family, not by the URL segment it answers at: in the
// address book list's card and rename form, the book page's heading and
// title, and the dashboard's recent contacts.
func TestAddressBookPagesShowTheDisplayName(t *testing.T) {
	family := "Family"
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		1: {ID: 1, UserID: 100, Name: "3f0e9c1a-8b7d-4c2e", DisplayName: &family},
	}}
	contacts := &recentContactRepo{
		fakeContactRepo: &fakeContactRepo{contacts: map[string]*store.Contact{}},
		recent:          []store.Contact{{ID: 1, AddressBookID: 1, UID: "alice", ResourceName: "alice", RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nEND:VCARD\r\n", LastModified: time.Now()}},
	}
	handler := NewHandler(&config.Config{}, &store.Store{
		Calendars:    &fakeCalendarRepo{listAccessible: []store.CalendarAccess{}},
		AddressBooks: books,
		AppPasswords: &fakeAppPasswordRepo{},
		Events:       &fakeEventRepo{recent: []store.Event{}},
		Contacts:     contacts,
		Users:        &fakeUserRepo{users: map[int64]*store.User{100: {ID: 100, PrimaryEmail: "owner@example.com"}}},
		ACLEntries:   &fakeACLRepo{},
	}, nil, dav.ValidateCalendarObject, dav.EventInstances)
	user := &store.User{ID: 100, PrimaryEmail: "owner@example.com"}

	list := httptest.NewRecorder()
	listReq := httptest.NewRequest(http.MethodGet, "/addressbooks", nil)
	handler.AddressBooks(list, listReq.WithContext(auth.WithUser(listReq.Context(), user)))

	view := httptest.NewRecorder()
	viewReq := httptest.NewRequest(http.MethodGet, "/addressbooks/1", nil)
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("id", "1")
	viewReq = viewReq.WithContext(context.WithValue(viewReq.Context(), chi.RouteCtxKey, rctx))
	handler.ViewAddressBook(view, viewReq.WithContext(auth.WithUser(viewReq.Context(), user)))

	dashboard := httptest.NewRecorder()
	dashboardReq := httptest.NewRequest(http.MethodGet, "/", nil)
	handler.Dashboard(dashboard, dashboardReq.WithContext(auth.WithUser(dashboardReq.Context(), user)))

	for _, page := range []struct {
		name  string
		rr    *httptest.ResponseRecorder
		label *regexp.Regexp
	}{
		{"list card", list, regexp.MustCompile(`class="addressbook-name">\s*👥 Family\s`)},
		{"rename form", list, regexp.MustCompile(`<input type="text" name="name" value="Family"`)},
		{"view heading", view, regexp.MustCompile(`<h1>Family</h1>`)},
		{"view title", view, regexp.MustCompile(`<title>Family - Address Book - CalCard</title>`)},
		{"dashboard recent contact", dashboard, regexp.MustCompile(`class="recent-meta">\s*Family\s`)},
	} {
		if page.rr.Code != http.StatusOK {
			t.Fatalf("%s = %d: %s", page.name, page.rr.Code, page.rr.Body.String())
		}
		if !page.label.MatchString(page.rr.Body.String()) {
			t.Errorf("%s does not show the display name Family", page.name)
		}
	}
}
