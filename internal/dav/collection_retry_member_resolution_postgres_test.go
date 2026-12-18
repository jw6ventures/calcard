package dav

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// exactMemberOverlay is calendar W's event repository that, the first time a
// URL naming x.txt is resolved and finds only the legacy member x, commits a
// member x.txt right after that read: the URL then names x.txt, while the
// request goes on evaluating its If header against x.
type exactMemberOverlay struct {
	store.EventRepository
	calendarID int64
	committed  atomic.Bool
}

func (o *exactMemberOverlay) ListMetadataByResourceNames(ctx context.Context, calendarID int64, resourceNames []string) ([]store.Event, error) {
	events, err := o.EventRepository.ListMetadataByResourceNames(ctx, calendarID, resourceNames)
	if err == nil && calendarID == o.calendarID && slices.Contains(resourceNames, "x.txt") && o.committed.CompareAndSwap(false, true) {
		if _, err := o.EventRepository.Upsert(context.WithoutCancel(ctx), store.Event{CalendarID: calendarID, UID: "uid-exact", ResourceName: "x.txt", RawICAL: buildCalendarObject(buildVEvent("uid-exact")), ETag: "etag-exact"}); err != nil {
			return nil, err
		}
	}
	return events, err
}

// The PostgreSQL counterpart of the in-memory retries: an If header tagged
// /dav/calendars/W/x.txt is evaluated against the legacy member x, and the
// member x.txt is committed right after. The store finds the URL no longer
// names x and refuses the write as changed; the retry evaluates the header
// again against x.txt. A list x.txt matches lets MKCOL, MKCALENDAR and a
// calendar collection COPY create their collection, 201; a header only x
// matched fails with 412 and creates nothing.
func TestPostgres_CollectionWriteRetryEvaluatesItsIfHeaderAgainstTheMemberAURLNowNames(t *testing.T) {
	for _, write := range []struct {
		method, target string
		header         map[string]string
		created        func(t *testing.T, db *store.Store, user *store.User) bool
	}{
		{method: "MKCOL", target: "/dav/addressbooks/New/", created: func(t *testing.T, db *store.Store, user *store.User) bool {
			books, err := db.AddressBooks.ListByUser(t.Context(), user.ID)
			if err != nil {
				t.Fatal(err)
			}
			return slices.ContainsFunc(books, func(book store.AddressBook) bool { return book.Name == "New" })
		}},
		{method: "MKCALENDAR", target: "/dav/calendars/NewCal/", created: calendarNamedCreated("NewCal")},
		{method: "COPY", target: "/dav/calendars/Src/", header: map[string]string{"Destination": "/dav/calendars/Copy/", "Depth": depthInfinity}, created: calendarNamedCreated("Copy")},
	} {
		for _, condition := range []struct {
			name, ifHeader string
			want           int
		}{
			{"a list the new member matches", `</dav/calendars/W/x.txt> (["etag-x"]) (["etag-exact"])`, http.StatusCreated},
			{"a list only the legacy member matched", `</dav/calendars/W/x.txt> (["etag-x"])`, http.StatusPreconditionFailed},
		} {
			t.Run(write.method+"/"+condition.name, func(t *testing.T) {
				db := newDAVPostgresStore(t)
				user, err := db.Users.UpsertOAuthUser(t.Context(), "retry-member", "retry-member@example.test", "Retry Member", "Retry")
				if err != nil {
					t.Fatal(err)
				}
				var calendarW int64
				for _, slug := range []string{"w", "src"} {
					name := map[string]string{"w": "W", "src": "Src"}[slug]
					cal, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: name, Slug: &slug})
					if err != nil {
						t.Fatal(err)
					}
					if slug == "w" {
						calendarW = cal.ID
					}
				}
				if _, err := db.Events.Upsert(t.Context(), store.Event{CalendarID: calendarW, UID: "uid-x", ResourceName: "x", RawICAL: buildCalendarObject(buildVEvent("uid-x")), ETag: "etag-x"}); err != nil {
					t.Fatal(err)
				}
				overlay := &exactMemberOverlay{EventRepository: db.Events, calendarID: calendarW}
				db.Events = overlay
				header := map[string]string{"If": condition.ifHeader}
				for key, value := range write.header {
					header[key] = value
				}
				rr := requestAsUser(NewDavServer(Options{Store: db}), user, write.method, write.target, "", header)
				if !overlay.committed.Load() {
					t.Fatal("x.txt was never committed: the If header did not resolve the URL")
				}
				if rr.Code != condition.want {
					t.Fatalf("%s = %d, want %d: %s", write.method, rr.Code, condition.want, rr.Body.String())
				}
				if created := write.created(t, db, user); created != (condition.want == http.StatusCreated) {
					t.Fatalf("collection created = %v, want %v", created, condition.want == http.StatusCreated)
				}
			})
		}
	}
}

func calendarNamedCreated(slug string) func(t *testing.T, db *store.Store, user *store.User) bool {
	return func(t *testing.T, db *store.Store, user *store.User) bool {
		calendars, err := db.Calendars.ListByUser(t.Context(), user.ID)
		if err != nil {
			t.Fatal(err)
		}
		return slices.ContainsFunc(calendars, func(cal store.Calendar) bool {
			return cal.Slug != nil && *cal.Slug == strings.ToLower(slug)
		})
	}
}
