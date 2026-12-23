package dav

import (
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// collectionBodyFixture is an owner's calendar "source" of large events and
// calendar "target" of one, counting the octets PostgreSQL returns.
type collectionBodyFixture struct {
	db             *store.Store
	h              *DavServer
	owner          *store.User
	source, target *store.Calendar
	rowBytes       *rowBytesCounter
}

func newCollectionBodyFixture(t *testing.T, members int, body func(uid string) string) collectionBodyFixture {
	t.Helper()
	db, rowBytes := newDAVPostgresStoreCountingRowBytes(t)
	ctx := t.Context()
	owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	f := collectionBodyFixture{db: db, h: NewDavServer(Options{Store: db}), owner: owner, rowBytes: rowBytes}
	create := func(slug string, members int) *store.Calendar {
		calendar, err := db.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: slug, Slug: &slug})
		if err != nil {
			t.Fatal(err)
		}
		uid := slug + "-0"
		if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: calendar.ID, UID: uid, ResourceName: uid, RawICAL: body(uid), ETag: uid}); err != nil {
			t.Fatal(err)
		}
		// PostgreSQL clones the rest, whose bodies differ in their UIDs alone.
		if err := execRetrySQLErr(ctx, db, `
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, recurrence_start, recurrence_until)
SELECT calendar_id, $2 || n, $2 || n, replace(raw_ical, 'UID:' || uid, 'UID:' || $2 || n), $2 || n, summary, description, location, dtstart, dtend, all_day, recurrence_start, recurrence_until
FROM events, generate_series(1, $3::int) AS n WHERE calendar_id = $1`, calendar.ID, slug+"-", members-1); err != nil {
			t.Fatal(err)
		}
		return calendar
	}
	f.source, f.target = create("source", members), create("target", 1)
	rowBytes.total.Store(0)
	return f
}

func (f collectionBodyFixture) serve(t *testing.T, method, destination string, header map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, "/dav/calendars/source/", nil)
	if destination != "" {
		req.Header.Set("Destination", "/dav/calendars/"+destination+"/")
	}
	for name, value := range header {
		req.Header.Set(name, value)
	}
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req.WithContext(auth.WithUser(t.Context(), f.owner)))
	return rr
}

// A collection DELETE needs its members' names and entity tags alone.
func TestPostgres_CalendarCollectionDeleteReadsNoBodies(t *testing.T) {
	f := newCollectionBodyFixture(t, 4, func(uid string) string { return largeCalendarObject(uid, largeMemberBody) })
	if rr := f.serve(t, http.MethodDelete, "", nil); rr.Code != http.StatusNoContent {
		t.Fatalf("DELETE = %d, want 204: %s", rr.Code, rr.Body.String())
	}
	if got := f.rowBytes.total.Load(); got > unreadBodyBudget {
		t.Errorf("DELETE was returned %d octets by PostgreSQL, want at most %d", got, unreadBodyBudget)
	}
	if calendarWithSlug(t, f.db, f.owner.ID, "source") != nil {
		t.Error("the calendar outlived its DELETE")
	}
}

// A collection request refused by its preconditions reads no member's body,
// however often it is repeated, and leaves both calendars as they were.
func TestPostgres_RefusedCalendarCollectionRequestsReadNoBodies(t *testing.T) {
	for _, tc := range []struct {
		name, method, destination string
		header                    map[string]string
	}{
		{"DELETE", http.MethodDelete, "", map[string]string{"If-Match": `"stale"`}},
		{"COPY", "COPY", "created", map[string]string{"If-Match": `"stale"`}},
		{"MOVE", "MOVE", "created", map[string]string{"If-Match": `"stale"`}},
		{"COPY over a calendar", "COPY", "target", map[string]string{"If-Match": `"stale"`}},
		{"MOVE over a calendar", "MOVE", "target", map[string]string{"If-Match": `"stale"`}},
		{"MOVE under a false If header", "MOVE", "created", map[string]string{"If": `(["stale"])`}},
		{"MOVE refusing to overwrite", "MOVE", "target", map[string]string{"Overwrite": "F"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newCollectionBodyFixture(t, 4, func(uid string) string { return largeCalendarObject(uid, largeMemberBody) })
			for range 5 {
				f.rowBytes.total.Store(0)
				if rr := f.serve(t, tc.method, tc.destination, tc.header); rr.Code != http.StatusPreconditionFailed {
					t.Fatalf("%s = %d, want 412: %s", tc.name, rr.Code, rr.Body.String())
				}
				if got := f.rowBytes.total.Load(); got > unreadBodyBudget {
					t.Fatalf("refused %s was returned %d octets by PostgreSQL, want at most %d", tc.name, got, unreadBodyBudget)
				}
			}
			if got := len(storedMembersByName(t, f.db, f.source.ID)); got != 4 {
				t.Errorf("source holds %d members after refused requests, want 4", got)
			}
			if got := len(storedMembersByName(t, f.db, f.target.ID)); got != 1 {
				t.Errorf("target holds %d members after refused requests, want 1", got)
			}
		})
	}
}

// Replacing a calendar reads the bodies of the members it stores and none of
// those it removes.
func TestPostgres_CalendarCollectionOverwriteReadsNoReplacedBodies(t *testing.T) {
	for _, method := range []string{"COPY", "MOVE"} {
		t.Run(method, func(t *testing.T) {
			f := newCollectionBodyFixture(t, 2, func(uid string) string {
				if strings.HasPrefix(uid, "target") {
					return largeCalendarObject(uid, largeMemberBody)
				}
				return buildCalendarObject(buildVEvent(uid, "SUMMARY:x"))
			})
			if rr := f.serve(t, method, "target", nil); rr.Code != http.StatusNoContent {
				t.Fatalf("%s = %d, want 204: %s", method, rr.Code, rr.Body.String())
			}
			if got := f.rowBytes.total.Load(); got > unreadBodyBudget {
				t.Errorf("%s was returned %d octets by PostgreSQL, want at most %d", method, got, unreadBodyBudget)
			}
			replaced := calendarWithSlug(t, f.db, f.owner.ID, "target")
			if replaced == nil || replaced.ID == f.target.ID {
				t.Fatalf("target after %s = %+v, want a new calendar", method, replaced)
			}
			members := storedMembersByName(t, f.db, replaced.ID)
			if len(members) != 2 || members["source-0"].RawICAL == "" || members["source-1"].RawICAL == "" {
				t.Errorf("target holds %v, want the source's two members", members)
			}
		})
	}
}

// The heap a collection COPY or MOVE peaks at is set by its body batches, not
// by how much the calendar stores, whether a body's octets are properties no
// column holds or a description the store indexes beside the body.
func TestPostgres_CalendarCollectionTransferHeapDoesNotGrowWithStoredBodies(t *testing.T) {
	skipUnderRace(t, "the race detector changes what the heap holds")
	const (
		memberBytes   = 4 << 20
		allowedGrowth = 48 << 20
	)
	for _, shape := range []struct {
		name string
		body func(uid string) string
	}{
		{"unindexed properties", func(uid string) string { return largeCalendarObject(uid, memberBytes) }},
		{"description", func(uid string) string {
			return buildCalendarObject(buildVEvent(uid, "DTSTART:20240101T000000Z", "SUMMARY:x",
				"DESCRIPTION:"+strings.Repeat(strings.Repeat("d", 60)+"\r\n ", memberBytes/63)+"d"))
		}},
	} {
		for _, method := range []string{"COPY", "MOVE"} {
			t.Run(shape.name+"/"+method, func(t *testing.T) {
				peakFor := func(stored int) uint64 {
					members := stored / memberBytes
					f := newCollectionBodyFixture(t, members, shape.body)
					before := storedMemberDescriptions(t, f, f.source.ID)
					var rr *httptest.ResponseRecorder
					peak := peakHeapDuring(func() { rr = f.serve(t, method, "created", nil) })
					if rr.Code != http.StatusCreated {
						t.Fatalf("%s of %d MiB = %d, want 201: %.300s", method, stored>>20, rr.Code, rr.Body.String())
					}
					after := storedMemberDescriptions(t, f, calendarWithSlug(t, f.db, f.owner.ID, "created").ID)
					if len(after) != members {
						t.Fatalf("%s stored %d members, want %d", method, len(after), members)
					}
					for uid, description := range before {
						if after[uid] != description {
							t.Errorf("%s stored %s with description and body sizes %v, want %v", method, uid, after[uid], description)
						}
					}
					return peak
				}
				small, large := peakFor(32<<20), peakFor(128<<20)
				t.Logf("%s peak heap: +%d MiB for 32 MiB stored, +%d MiB for 128 MiB", method, small>>20, large>>20)
				if large > small+allowedGrowth {
					t.Errorf("%s peak heap grew from %d MiB to %d MiB as stored data grew from 32 to 128 MiB", method, small>>20, large>>20)
				}
			})
		}
	}
}

// A transfer indexes a member's text alike whether the preflight carried it or,
// past maxTransferTextBytes, the store read it back from the body: white space
// ending a content line is dropped, and an escaped newline before it kept.
func TestPostgres_CalendarCollectionTransferIndexesTextAlikeOnBothSidesOfTheTextBound(t *testing.T) {
	const descriptionLines = (maxTransferTextBytes*5/8)/60 + 1
	description := strings.Repeat("d", 60*descriptionLines)
	folded := strings.Repeat(strings.Repeat("d", 60)+"\r\n ", descriptionLines)
	for _, ending := range []struct{ name, written, indexed string }{
		{"nothing", "", ""},
		{"spaces", "  ", ""},
		{"a tab", "\t", ""},
		{"a no-break space", "\u00a0", ""},
		{"an escaped newline", `\n`, "\n"},
		{"an escaped newline and spaces", `\n  `, "\n"},
		{"spaces and an escaped newline", `  \n`, "  \n"},
		{"escaped punctuation and a space", `\,\;\\ `, `,;\`},
	} {
		for _, method := range []string{"COPY", "MOVE"} {
			t.Run(ending.name+"/"+method, func(t *testing.T) {
				// Either description fits the bound, and the two together pass it.
				f := newCollectionBodyFixture(t, 2, func(uid string) string {
					return buildCalendarObject(buildVEvent(uid, "DTSTART:20240101T000000Z", "SUMMARY:Lunch"+ending.written,
						"LOCATION:Cafe"+ending.written, "DESCRIPTION:"+folded+"end"+ending.written))
				})
				if rr := f.serve(t, method, "created", nil); rr.Code != http.StatusCreated {
					t.Fatalf("%s = %d, want 201: %.300s", method, rr.Code, rr.Body.String())
				}
				members := storedMembersByName(t, f.db, calendarWithSlug(t, f.db, f.owner.ID, "created").ID)
				for _, name := range []string{"source-0", "source-1"} {
					member := members[name]
					if member.Summary == nil || member.Location == nil || member.Description == nil {
						t.Fatalf("%s is stored without its text", name)
					}
					if want := "Lunch" + ending.indexed; *member.Summary != want {
						t.Errorf("%s summary = %q, want %q", name, *member.Summary, want)
					}
					if want := "Cafe" + ending.indexed; *member.Location != want {
						t.Errorf("%s location = %q, want %q", name, *member.Location, want)
					}
					if want := description + "end" + ending.indexed; *member.Description != want {
						t.Errorf("%s description of %d octets ends %q, want %d octets ending %q", name,
							len(*member.Description), (*member.Description)[max(0, len(*member.Description)-10):], len(want), want[len(want)-10:])
					}
				}
			})
		}
	}
}

// storedMemberDescriptions maps each member of a calendar to the sizes of its
// description column and body, read a member at a time.
func storedMemberDescriptions(t *testing.T, f collectionBodyFixture, calendarID int64) map[string][2]int {
	t.Helper()
	listed, err := f.db.ListCalendarMemberMetadata(t.Context(), calendarID)
	if err != nil {
		t.Fatal(err)
	}
	sizes := make(map[string][2]int, len(listed))
	for _, member := range listed {
		event, err := f.db.Events.GetByResourceName(t.Context(), calendarID, member.ResourceName)
		if err != nil || event == nil {
			t.Fatalf("read %s: %v", member.ResourceName, err)
		}
		description := 0
		if event.Description != nil {
			description = len(*event.Description)
		}
		sizes[member.UID] = [2]int{description, len(event.RawICAL)}
	}
	return sizes
}

// peakHeapDuring is how far run raises the heap above what it held before.
func peakHeapDuring(run func()) uint64 {
	var stats runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&stats)
	base := stats.HeapAlloc
	sampler := startPeakHeapSampler()
	run()
	return max(sampler.finish(), base) - base
}
