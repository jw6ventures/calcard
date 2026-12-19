package dav

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// recordingCalendarObjectWriter applies every calendar object write, recording
// the state each was decided on, without reading the stored object itself.
type recordingCalendarObjectWriter struct{ writes []store.CalendarObjectWrite }

func (w *recordingCalendarObjectWriter) PutCalendarObject(_ context.Context, write store.CalendarObjectWrite) (*store.CalendarObjectWriteResult, error) {
	w.writes = append(w.writes, write)
	return &store.CalendarObjectWriteResult{Created: !write.ExpectedState.Exists}, nil
}

// recordingContactObjectWriter is recordingCalendarObjectWriter for contacts.
type recordingContactObjectWriter struct{ writes []store.ContactObjectWrite }

func (w *recordingContactObjectWriter) PutContactObject(_ context.Context, write store.ContactObjectWrite) (*store.ContactObjectWriteResult, error) {
	w.writes = append(w.writes, write)
	return &store.ContactObjectWriteResult{Created: !write.ExpectedState.Exists}, nil
}

// A PUT reads the member it would replace once, to choose between DAV:bind
// and DAV:write-content and to evaluate its preconditions, and reads it
// without its body: the write is decided on the member's identity and
// validators and replaces the body. The store makes its own read where it
// writes. GetByResourceName, which carries the body, is never called.
func TestPutReadsTheExistingMemberOnceWithoutItsBody(t *testing.T) {
	modified := time.Date(2024, 6, 1, 12, 0, 0, 0, time.UTC)
	user := &store.User{ID: 1}
	t.Run("calendar", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			exists bool
			want   int
		}{{"update", true, http.StatusNoContent}, {"create", false, http.StatusCreated}} {
			t.Run(tc.name, func(t *testing.T) {
				events := &fakeEventRepo{events: map[string]*store.Event{}}
				if tc.exists {
					events.events["1:event"] = &store.Event{ID: 7, CalendarID: 1, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "old", LastModified: modified}
				}
				writer := &recordingCalendarObjectWriter{}
				h := &DavServer{store: &store.Store{
					Calendars:       &fakeCalendarRepo{accessible: []store.CalendarAccess{{Calendar: store.Calendar{ID: 1, UserID: 1, Name: "Work"}, Editor: true}}},
					Events:          events,
					CalendarObjects: writer,
				}}
				rr := putResource(h, user, "/dav/calendars/1/event.ics", buildCalendarObject(buildVEvent("event", "SUMMARY:new")), nil)
				if rr.Code != tc.want {
					t.Fatalf("PUT = %d, want %d: %s", rr.Code, tc.want, rr.Body.String())
				}
				if events.metadataLookupCount != 1 || events.resourceLookupCount != 0 {
					t.Errorf("PUT read the member %d times without its body and %d times with it, want 1 and 0", events.metadataLookupCount, events.resourceLookupCount)
				}
				want := store.CalendarObjectResourceState{}
				if tc.exists {
					want = store.CalendarObjectResourceState{Exists: true, ID: 7, ETag: "old", LastModified: modified}
				}
				if len(writer.writes) != 1 || *writer.writes[0].ExpectedState != want {
					t.Errorf("writes %+v, want one pinning %+v", writer.writes, want)
				}
			})
		}
	})
	t.Run("address book", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			exists bool
			want   int
		}{{"update", true, http.StatusNoContent}, {"create", false, http.StatusCreated}} {
			t.Run(tc.name, func(t *testing.T) {
				contacts := &fakeContactRepo{contacts: map[string]*store.Contact{}}
				stored := buildVCard("3.0", "UID:alice", "FN:Alice")
				if tc.exists {
					contacts.contacts["5:alice"] = &store.Contact{ID: 7, AddressBookID: 5, UID: "alice", ResourceName: "alice", RawVCard: stored, ETag: "old", LastModified: modified}
				}
				writer := &recordingContactObjectWriter{}
				h := &DavServer{store: &store.Store{
					AddressBooks:   twoAddressBooks("Contacts", "Archive", time.Time{}),
					Contacts:       contacts,
					ContactObjects: writer,
				}}
				rr := putResource(h, user, "/dav/addressbooks/5/alice.vcf", buildVCard("3.0", "UID:alice", "FN:Alice Example"), nil)
				if rr.Code != tc.want {
					t.Fatalf("PUT = %d, want %d: %s", rr.Code, tc.want, rr.Body.String())
				}
				if contacts.metadataLookupCount != 1 || contacts.resourceLookupCount != 0 {
					t.Errorf("PUT read the member %d times without its body and %d times with it, want 1 and 0", contacts.metadataLookupCount, contacts.resourceLookupCount)
				}
				want := store.DAVResourceState{}
				if tc.exists {
					// The unread body is pinned by the identity and validators
					// every write moves (store.ContactDAVResourceState).
					want = store.DAVResourceState{Exists: true, ID: 7, UID: "alice", ResourceName: "alice", ETag: "old", LastModified: modified, BodyUnread: true}
				}
				if len(writer.writes) != 1 {
					t.Fatalf("writes %+v, want one", writer.writes)
				}
				got := writer.writes[0].ExpectedState
				got.ACL = nil
				if got != want {
					t.Errorf("write pinned %+v, want %+v", got, want)
				}
			})
		}
	})
}

// ListMetadataByResourceNames, which a PUT reads the member it replaces
// through, resolves a name to the row GetByResourceName resolves it to, for
// events and contacts alike: the row stored under the name, the legacy row
// stored with an empty name only under that empty name and not under its UID,
// and nothing for a name no row holds.
func TestPostgres_MetadataReadResolvesNamesAsGetByResourceName(t *testing.T) {
	db := newDAVPostgresStore(t)
	ctx := t.Context()
	user, err := db.Users.UpsertOAuthUser(ctx, "names", "names@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"named", "legacy-uid", "", "missing"}

	t.Run("events", func(t *testing.T) {
		cal, err := db.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "Names"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: "named-uid", ResourceName: "named", RawICAL: buildCalendarObject(buildVEvent("named-uid")), ETag: "e-named"}); err != nil {
			t.Fatal(err)
		}
		if err := execRetrySQLErr(ctx, db, `INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag) VALUES ($1, 'legacy-uid', '', $2, 'e-legacy')`, cal.ID, buildCalendarObject(buildVEvent("legacy-uid"))); err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			full, err := db.Events.GetByResourceName(ctx, cal.ID, name)
			if err != nil {
				t.Fatal(err)
			}
			metadata, err := db.Events.ListMetadataByResourceNames(ctx, cal.ID, []string{name})
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case full == nil && len(metadata) == 0:
			case full == nil || len(metadata) != 1:
				t.Errorf("name %q: GetByResourceName = %+v, metadata read = %+v", name, full, metadata)
			default:
				m := metadata[0]
				if m.ID != full.ID || m.UID != full.UID || m.ResourceName != full.ResourceName || m.ETag != full.ETag ||
					!m.LastModified.Equal(full.LastModified) || m.RawICAL != "" || m.BodySize != len(full.RawICAL) {
					t.Errorf("name %q: metadata read %+v, GetByResourceName %+v", name, m, *full)
				}
			}
			if name == "missing" && full != nil {
				t.Errorf("a missing name resolved to %+v", *full)
			}
		}
	})

	t.Run("contacts", func(t *testing.T) {
		book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Names"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "named-uid", ResourceName: "named", RawVCard: buildVCard("3.0", "UID:named-uid", "FN:Named"), ETag: "e-named"}); err != nil {
			t.Fatal(err)
		}
		if err := execRetrySQLErr(ctx, db, `INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag) VALUES ($1, 'legacy-uid', '', $2, 'e-legacy')`, book.ID, buildVCard("3.0", "UID:legacy-uid", "FN:Legacy")); err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			full, err := db.Contacts.GetByResourceName(ctx, book.ID, name)
			if err != nil {
				t.Fatal(err)
			}
			metadata, err := db.Contacts.ListMetadataByResourceNames(ctx, book.ID, []string{name})
			if err != nil {
				t.Fatal(err)
			}
			switch {
			case full == nil && len(metadata) == 0:
			case full == nil || len(metadata) != 1:
				t.Errorf("name %q: GetByResourceName = %+v, metadata read = %+v", name, full, metadata)
			default:
				m := metadata[0]
				if m.ID != full.ID || m.UID != full.UID || m.ResourceName != full.ResourceName || m.ETag != full.ETag ||
					!m.LastModified.Equal(full.LastModified) || m.RawVCard != "" || m.BodySize != len(full.RawVCard) {
					t.Errorf("name %q: metadata read %+v, GetByResourceName %+v", name, m, *full)
				}
			}
			if name == "missing" && full != nil {
				t.Errorf("a missing name resolved to %+v", *full)
			}
		}
	})
}
