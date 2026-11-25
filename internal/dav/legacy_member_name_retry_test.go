package dav

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// vanishingCalendarWriter loses its first write as if the member the write was
// authorized against had been removed by another request meanwhile: it
// removes that member and reports the state change, then writes normally.
type vanishingCalendarWriter struct {
	events *fakeEventRepo
	remove string
	raced  bool
}

func (w *vanishingCalendarWriter) PutCalendarObject(ctx context.Context, write store.CalendarObjectWrite) (*store.CalendarObjectWriteResult, error) {
	if !w.raced {
		w.raced = true
		delete(w.events.events, w.remove)
		return nil, store.ErrResourceStateChanged
	}
	existing, _ := w.events.GetByResourceName(ctx, write.CalendarID, write.ResourceName)
	event, err := w.events.Upsert(ctx, store.Event{CalendarID: write.CalendarID, UID: write.UID, ResourceName: write.ResourceName, RawICAL: write.RawICAL, ETag: write.ETag})
	return &store.CalendarObjectWriteResult{Event: event, Created: existing == nil}, err
}

type vanishingContactWriter struct {
	contacts *fakeContactRepo
	remove   string
	raced    bool
}

func (w *vanishingContactWriter) PutContactObject(ctx context.Context, write store.ContactObjectWrite) (*store.ContactObjectWriteResult, error) {
	if !w.raced {
		w.raced = true
		delete(w.contacts.contacts, w.remove)
		return nil, store.ErrResourceStateChanged
	}
	existing, _ := w.contacts.GetByResourceName(ctx, write.AddressBookID, write.ResourceName)
	contact, err := w.contacts.Upsert(ctx, store.Contact{AddressBookID: write.AddressBookID, UID: write.UID, ResourceName: write.ResourceName, RawVCard: write.RawVCard, ETag: write.ETag})
	return &store.ContactObjectWriteResult{Contact: contact, Created: existing == nil}, err
}

// A PUT to the client's own URL of a legacy member resolves to that member. If
// the member is removed while the write is in flight, the retry resolves the
// URL afresh: with no legacy member left it names the member the URL's own
// name gives, so the PUT creates that one, and its Location answers.
func TestPutRetryResolvesTheRequestURIAfresh(t *testing.T) {
	for _, test := range []struct{ target, location, legacyHref, uid string }{
		{target: "/dav/calendars/1/x.txt", location: "/dav/calendars/1/x.txt.ics", legacyHref: "/dav/calendars/1/x.ics", uid: "legacy-x"},
		{target: "/dav/addressbooks/5/alice@example.com", location: "/dav/addressbooks/5/alice@example.com.vcf", legacyHref: "/dav/addressbooks/5/alice@example.vcf", uid: "legacy-alice"},
	} {
		t.Run(test.target, func(t *testing.T) {
			h, user := legacyNameServer()
			h.store.CalendarObjects = &vanishingCalendarWriter{events: h.store.Events.(*fakeEventRepo), remove: "1:legacy-x"}
			h.store.ContactObjects = &vanishingContactWriter{contacts: h.store.Contacts.(*fakeContactRepo), remove: "5:legacy-alice"}

			put := putMember(h, user, test.target, test.uid)
			if put.Code != http.StatusCreated || put.Header().Get("Location") != test.location {
				t.Fatalf("PUT %s after its legacy member vanished = %d with Location %q, want 201 with %s: %s", test.target, put.Code, put.Header().Get("Location"), test.location, put.Body.String())
			}
			for href, want := range map[string]int{test.location: http.StatusOK, test.target: http.StatusOK, test.legacyHref: http.StatusNotFound} {
				if rr := serveDirectAs(h.Get, user, http.MethodGet, href, "", ""); rr.Code != want {
					t.Errorf("GET %s = %d, want %d", href, rr.Code, want)
				}
			}
		})
	}
}

// The cost of the fallback: a stored name cannot tell a member written before
// names kept their dots from one written since, so any member whose name is
// what a URL's last extension leaves answers at that URL while no member has
// the URL's full name. meeting answers at meeting.2026, for reading and for
// removal alike.
func TestAMemberAnswersAtItsNameWithAnyExtensionNoMemberHas(t *testing.T) {
	h, user := memberIdentityServer()
	if rr := putMember(h, user, "/dav/calendars/1/meeting", "meeting"); rr.Code != http.StatusCreated {
		t.Fatalf("PUT meeting = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := serveDirectAs(h.Get, user, http.MethodGet, "/dav/calendars/1/meeting.2026", "", ""); rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), "UID:meeting") {
		t.Errorf("GET meeting.2026 = %d, want the member meeting: %s", rr.Code, rr.Body.String())
	}
	if rr := serveDirectAs(h.Delete, user, http.MethodDelete, "/dav/calendars/1/meeting.2026", "", ""); rr.Code != http.StatusNoContent {
		t.Fatalf("DELETE meeting.2026 = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := serveDirectAs(h.Get, user, http.MethodGet, "/dav/calendars/1/meeting.ics", "", ""); rr.Code != http.StatusNotFound {
		t.Errorf("GET meeting.ics after DELETE meeting.2026 = %d, want 404", rr.Code)
	}
}

// The retries of DELETE, COPY and MOVE re-enter their handlers through
// invalidateRequestResolution, which forgets the member the Request-URI
// resolved to and resolves it again: once the legacy member x is gone and a
// member x.txt exists, x.txt names that member, by the parsed target and by
// the canonical path its state is kept at alike.
func TestInvalidateRequestResolutionResolvesTheRequestURIAgain(t *testing.T) {
	h, user := legacyNameServer()
	events := h.store.Events.(*fakeEventRepo)
	req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/1/x.txt", nil)
	req = ensureRequestCaches(req.WithContext(auth.WithUser(req.Context(), user)))
	if err := h.resolvePrimaryMemberName(req); err != nil {
		t.Fatal(err)
	}
	if got := parsedDAVTarget(req.Context(), req.URL.Path).ResourceName; got != "x" {
		t.Fatalf("x.txt first resolves to %q, want the legacy member x", got)
	}

	delete(events.events, "1:legacy-x")
	events.events["1:new-x"] = &store.Event{ID: 9, CalendarID: 1, UID: "new-x", ResourceName: "x.txt", RawICAL: buildCalendarObject(buildVEvent("new-x")), ETag: "n"}
	if err := h.invalidateRequestResolution(req); err != nil {
		t.Fatal(err)
	}
	if got := parsedDAVTarget(req.Context(), req.URL.Path).ResourceName; got != "x.txt" {
		t.Errorf("after the change x.txt resolves to %q, want x.txt", got)
	}
	if got, err := h.canonicalDAVPath(req.Context(), user, req.URL.Path); err != nil || got != "/dav/calendars/1/x.txt" {
		t.Errorf("canonical path after the change = %q (%v), want /dav/calendars/1/x.txt", got, err)
	}
}
