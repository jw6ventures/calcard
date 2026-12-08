package dav

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// A client following truncated pages has to end holding the collection as it
// is, whatever changes while it pages: a change to a resource it already holds
// is reported again, a removal of one is reported, and a resource added or
// removed before its page arrives is reported or left out accordingly. Each
// page is read from one snapshot of storage, which is what lets its token pass
// the changes it holds without passing one committed beside them.
func TestPostgres_SyncCollectionPagesThroughAChangingCalendar(t *testing.T) {
	database := newDAVPostgresStore(t)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "sync-pages", "sync-pages@example.test", "Sync", "Pages")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "Pages"})
	if err != nil {
		t.Fatal(err)
	}
	put := func(uid, name, summary string) {
		t.Helper()
		raw := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//CalCard//Test//EN\r\nBEGIN:VEVENT\r\nUID:" + uid +
			"\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260105T100000Z\r\nSUMMARY:" + summary + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
		if _, err := database.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: uid, ResourceName: name, RawICAL: raw, ETag: uid + "-" + summary}); err != nil {
			t.Fatalf("put %s: %v", uid, err)
		}
	}
	remove := func(uid string) {
		t.Helper()
		if err := database.Events.DeleteByUID(ctx, cal.ID, uid); err != nil {
			t.Fatalf("delete %s: %v", uid, err)
		}
	}
	for i := 1; i <= 15; i++ {
		name := fmt.Sprintf("event-%02d", i)
		put(name, name, "v1")
	}

	h := NewDavServer(Options{Store: database})
	collectionHref := fmt.Sprintf("/dav/calendars/%d/", cal.ID)
	report := func(token string) *httptest.ResponseRecorder {
		req := httptest.NewRequest("REPORT", collectionHref, strings.NewReader(syncCollectionLimitBody(token, 4)))
		req.Header.Set("Depth", "1")
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		return rr
	}
	href := func(name string) string { return collectionHref + name + ".ics" }

	walk := walkSyncChanging(t, report, collectionHref, "", 20, func(page int) {
		switch page {
		case 1:
			// The first page reported event-01 to event-04.
			remove("event-02")
			put("event-03", "event-03", "v2")
			put("event-16", "event-16", "v1")
			remove("event-09")
		case 2:
			// A name freed after its first report is bound again.
			put("event-02-again", "event-02", "v1")
		}
	})

	live, err := database.Events.ListForCalendar(ctx, cal.ID)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{}
	for _, event := range live {
		want[href(eventResourceName(event))] = true
	}
	for h, present := range walk.state {
		if present && !want[h] {
			t.Errorf("the client holds %s, which the calendar does not", h)
		}
	}
	for h := range want {
		if !walk.state[h] {
			t.Errorf("the client does not hold %s, which the calendar does", h)
		}
	}
	if walk.reported[href("event-03")] < 2 {
		t.Errorf("event-03 changed after its first report but was reported %d times", walk.reported[href("event-03")])
	}

	// The final token names the state the client now holds.
	again := walkSync(t, report, collectionHref, walk.token, 2)
	if len(again.state) != 0 {
		t.Fatalf("a sync from the final token reported %v, want nothing", again.state)
	}
}

// cleanupBeforeEventChanges and cleanupBeforeContactChanges run a hook ahead
// of each change-stream read, so a test can prune history between the
// retention check a sync makes on arrival and the read itself.
type cleanupBeforeEventChanges struct {
	store.EventRepository
	beforeRead func()
}

func (r cleanupBeforeEventChanges) ListChangesAfter(ctx context.Context, calendarID int64, after store.SyncCursor, removals bool, limit int) (store.SyncChanges[store.Event], error) {
	r.beforeRead()
	return r.EventRepository.ListChangesAfter(ctx, calendarID, after, removals, limit)
}

type cleanupBeforeContactChanges struct {
	store.ContactRepository
	beforeRead func()
}

func (r cleanupBeforeContactChanges) ListChangesAfter(ctx context.Context, addressBookID int64, after store.SyncCursor, removals bool, limit int) (store.SyncChanges[store.Contact], error) {
	r.beforeRead()
	return r.ContactRepository.ListChangesAfter(ctx, addressBookID, after, removals, limit)
}

func TestPostgres_SyncRejectsHistoryPrunedDuringTheRequest(t *testing.T) {
	for _, kind := range []string{"cal", "card"} {
		t.Run(kind, func(t *testing.T) {
			database := newDAVPostgresStore(t)
			ctx := t.Context()
			user, err := database.Users.UpsertOAuthUser(ctx, "retention", "retention@example.test", "Retention", "Test")
			if err != nil {
				t.Fatal(err)
			}
			var id int64
			var tokenTime time.Time
			var collectionPath string
			if kind == "card" {
				book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Retention"})
				if err != nil {
					t.Fatal(err)
				}
				id = book.ID
				if _, err := database.Contacts.Upsert(ctx, store.Contact{AddressBookID: id, UID: "gone", ResourceName: "gone", RawVCard: buildVCard("3.0", "UID:gone", "FN:Gone"), ETag: "e"}); err != nil {
					t.Fatal(err)
				}
				book, err = database.AddressBooks.GetByID(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				tokenTime = book.UpdatedAt
				if err := database.Contacts.DeleteByUID(ctx, id, "gone"); err != nil {
					t.Fatal(err)
				}
				collectionPath = fmt.Sprintf("/dav/addressbooks/%d/", id)
			} else {
				cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: user.ID, Name: "Retention"})
				if err != nil {
					t.Fatal(err)
				}
				id = cal.ID
				if _, err := database.Events.Upsert(ctx, store.Event{CalendarID: id, UID: "gone", ResourceName: "gone", RawICAL: "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nBEGIN:VEVENT\r\nUID:gone\r\nDTSTART:20240101T120000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", ETag: "e"}); err != nil {
					t.Fatal(err)
				}
				cal, err = database.Calendars.GetByID(ctx, id)
				if err != nil {
					t.Fatal(err)
				}
				tokenTime = cal.UpdatedAt
				if err := database.Events.DeleteByUID(ctx, id, "gone"); err != nil {
					t.Fatal(err)
				}
				collectionPath = fmt.Sprintf("/dav/calendars/%d/", id)
			}
			var history []store.DeletedResource
			if kind == "card" {
				var page store.SyncChanges[store.Contact]
				page, err = database.Contacts.ListChangesAfter(ctx, id, store.SyncCursorAt(tokenTime), true, 10)
				history = page.Removals
			} else {
				var page store.SyncChanges[store.Event]
				page, err = database.Events.ListChangesAfter(ctx, id, store.SyncCursorAt(tokenTime), true, 10)
				history = page.Removals
			}
			if err != nil || len(history) != 1 {
				t.Fatalf("history = %v, error = %v", history, err)
			}
			cfg := syncWindowConfig(time.Second)
			pruned := false
			repo := database.DeletedResources
			prune := func() {
				time.Sleep(time.Until(history[0].DeletedAt.Add(cfg.DAV.SyncHistoryRetention + 10*time.Millisecond)))
				n, err := repo.Cleanup(ctx, cfg.DAV.SyncHistoryRetention)
				if err != nil || n != 1 {
					t.Fatalf("pruned = %d, error = %v", n, err)
				}
				pruned = true
			}
			if kind == "card" {
				database.Contacts = cleanupBeforeContactChanges{ContactRepository: database.Contacts, beforeRead: prune}
			} else {
				database.Events = cleanupBeforeEventChanges{EventRepository: database.Events, beforeRead: prune}
			}
			h := NewDavServer(Options{Store: database, Config: cfg})
			req := httptest.NewRequest("REPORT", collectionPath, strings.NewReader(syncCollectionBody(buildSyncToken(kind, id, tokenTime))))
			req.Header.Set("Depth", "0")
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			if !pruned {
				t.Fatal("sync did not reach the concurrent cleanup")
			}
			assertErrorConditions(t, rr, http.StatusForbidden, davQN("valid-sync-token"))
		})
	}
}
