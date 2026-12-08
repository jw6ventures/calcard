package dav

import (
	"database/sql"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// seedLegacyDAVDeadProperties stores count empty dead properties at path
// directly, as data written before the per-resource quotas would be.
func seedLegacyDAVDeadProperties(t *testing.T, db *sql.DB, path string, count int) {
	t.Helper()
	if _, err := db.ExecContext(t.Context(), `
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name)
SELECT $1, 'urn:x', 'p' || lpad(n::text, 5, '0') FROM generate_series(1, $2::int) AS n`, path, count); err != nil {
		t.Fatalf("seed %d properties at %s: %v", count, path, err)
	}
}

func serveCopy(h *DavServer, user *store.User, source, destination string) *httptest.ResponseRecorder {
	req := httptest.NewRequest("COPY", source, nil)
	req.Header.Set("Destination", destination)
	req = req.WithContext(auth.WithUser(req.Context(), user))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

// RFC 4918 §11.5: a COPY whose copy could not store the source's dead
// properties -- here a source holding more than
// store.MaxDeadPropertiesPerResource of them, as data written before the
// quota may -- is refused with 507 (Insufficient Storage) and writes nothing.
// A collection COPY refused for the collection itself answers 507; one
// refused for a member answers RFC 4918 §9.8.5's 207 naming that member with
// 507, as it names members the preflight refuses.
func TestPostgres_CopyRefusesDeadPropertiesPastQuota(t *testing.T) {
	setup := func(t *testing.T) (*store.Store, *sql.DB, *DavServer, *store.User) {
		var db *sql.DB
		database := openDAVPostgresStore(t, func(dsn string) (*sql.DB, error) {
			var err error
			db, err = sql.Open("postgres", dsn)
			return db, err
		})
		user, err := database.Users.UpsertOAuthUser(t.Context(), "copy-quota", "copy-quota@example.test", "Copy Quota", "Test")
		if err != nil {
			t.Fatalf("create user: %v", err)
		}
		return database, db, NewDavServer(Options{Store: database}), user
	}
	calendarWithMembers := func(t *testing.T, database *store.Store, user *store.User, name string, members ...string) *store.Calendar {
		cal, err := database.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: name})
		if err != nil {
			t.Fatalf("create calendar: %v", err)
		}
		for _, member := range members {
			if _, err := database.PutCalendarObject(t.Context(), store.CalendarObjectWrite{
				CalendarID: cal.ID, UID: member, ResourceName: member,
				RawICAL: buildCalendarObject(buildVEvent(member, "SUMMARY:"+member)), ETag: member + "-etag",
			}); err != nil {
				t.Fatalf("seed %s: %v", member, err)
			}
		}
		return cal
	}

	t.Run("calendar object", func(t *testing.T) {
		database, db, h, user := setup(t)
		source := calendarWithMembers(t, database, user, "Source", "event")
		destination := calendarWithMembers(t, database, user, "Destination")
		seedLegacyDAVDeadProperties(t, db, fmt.Sprintf("/dav/calendars/%d/event", source.ID), store.MaxDeadPropertiesPerResource+1)

		rr := serveCopy(h, user, fmt.Sprintf("/dav/calendars/%d/event.ics", source.ID), fmt.Sprintf("/dav/calendars/%d/copied.ics", destination.ID))
		if rr.Code != http.StatusInsufficientStorage {
			t.Fatalf("COPY status = %d, want 507: %s", rr.Code, rr.Body.String())
		}
		if copied, err := database.Events.GetByResourceName(t.Context(), destination.ID, "copied"); err != nil || copied != nil {
			t.Fatalf("refused COPY bound the destination: %#v, %v", copied, err)
		}
	})

	t.Run("contact", func(t *testing.T) {
		database, db, h, user := setup(t)
		source, err := database.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: "Source"})
		if err != nil {
			t.Fatal(err)
		}
		destination, err := database.AddressBooks.Create(t.Context(), store.AddressBook{UserID: user.ID, Name: "Destination"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Contacts.Upsert(t.Context(), store.Contact{AddressBookID: source.ID, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "alice-etag"}); err != nil {
			t.Fatal(err)
		}
		seedLegacyDAVDeadProperties(t, db, fmt.Sprintf("/dav/addressbooks/%d/alice", source.ID), store.MaxDeadPropertiesPerResource+1)

		rr := serveCopy(h, user, fmt.Sprintf("/dav/addressbooks/%d/alice.vcf", source.ID), fmt.Sprintf("/dav/addressbooks/%d/copied.vcf", destination.ID))
		if rr.Code != http.StatusInsufficientStorage {
			t.Fatalf("COPY status = %d, want 507: %s", rr.Code, rr.Body.String())
		}
		if copied, err := database.Contacts.GetByResourceName(t.Context(), destination.ID, "copied"); err != nil || copied != nil {
			t.Fatalf("refused COPY bound the destination: %#v, %v", copied, err)
		}
	})

	t.Run("calendar collection", func(t *testing.T) {
		database, db, h, user := setup(t)
		source := calendarWithMembers(t, database, user, "Source", "event")
		seedLegacyDAVDeadProperties(t, db, calendarCollectionResourcePath(source.ID), store.MaxDeadPropertiesPerResource+1)

		rr := serveCopy(h, user, fmt.Sprintf("/dav/calendars/%d/", source.ID), "/dav/calendars/copied-calendar/")
		if rr.Code != http.StatusInsufficientStorage {
			t.Fatalf("COPY status = %d, want 507: %s", rr.Code, rr.Body.String())
		}
		assertNoCalendarCopy(t, database, user)
	})

	t.Run("calendar collection member", func(t *testing.T) {
		database, db, h, user := setup(t)
		source := calendarWithMembers(t, database, user, "Source", "kept", "crowded")
		seedLegacyDAVDeadProperties(t, db, fmt.Sprintf("/dav/calendars/%d/crowded", source.ID), store.MaxDeadPropertiesPerResource+1)

		rr := serveCopy(h, user, fmt.Sprintf("/dav/calendars/%d/", source.ID), "/dav/calendars/copied-calendar/")
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("COPY status = %d, want 207: %s", rr.Code, rr.Body.String())
		}
		crowded := fmt.Sprintf("/dav/calendars/%d/crowded.ics", source.ID)
		multistatus := decodeMultistatus(t, rr)
		if len(multistatus.Responses) != 1 {
			t.Fatalf("COPY named %d resources, want the crowded member alone: %s", len(multistatus.Responses), rr.Body.String())
		}
		if got := multistatus.responseForHref(t, crowded).Status; !strings.Contains(got, "507") {
			t.Fatalf("crowded member status = %q, want 507: %s", got, rr.Body.String())
		}
		assertNoCalendarCopy(t, database, user)
	})
}

func assertNoCalendarCopy(t *testing.T, database *store.Store, user *store.User) {
	t.Helper()
	calendars, err := database.Calendars.ListByUser(t.Context(), user.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, cal := range calendars {
		if cal.Slug != nil && *cal.Slug == "copied-calendar" {
			t.Fatalf("refused collection COPY created %#v", cal)
		}
	}
}
