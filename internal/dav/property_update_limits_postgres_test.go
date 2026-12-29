package dav

import (
	"context"
	"math"
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

type propertyUpdateFixture struct {
	database *store.Store
	queries  *davQueryCounter
	owner    *store.User
	calendar string
}

func newPropertyUpdateFixture(t *testing.T) *propertyUpdateFixture {
	t.Helper()
	database, queries := newDAVPostgresStoreCountingQueries(t)
	owner, err := database.Users.UpsertOAuthUser(t.Context(), "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	calendar, err := database.Calendars.Create(t.Context(), store.Calendar{UserID: owner.ID, Name: "Original"})
	if err != nil {
		t.Fatal(err)
	}
	return &propertyUpdateFixture{database: database, queries: queries, owner: owner, calendar: calendarCollectionResourcePath(calendar.ID)}
}

func (f *propertyUpdateFixture) server(limit int) *DavServer {
	cfg := &config.Config{}
	cfg.DAV.MaxRequestedProperties = limit
	return NewDavServer(Options{Store: f.database, Config: cfg})
}

// stored is the calendar's dead properties, by local name.
func (f *propertyUpdateFixture) stored(t *testing.T) map[string]string {
	t.Helper()
	properties, err := f.database.DeadProperties.ListByResources(context.Background(), []string{f.calendar})
	if err != nil {
		t.Fatal(err)
	}
	values := make(map[string]string, len(properties))
	for _, property := range properties {
		values[property.LocalName] = property.InnerXML
	}
	return values
}

// repeatedNote sets X:note count times, the last time to "last".
func repeatedNote(count int) string {
	return languageSet(strings.Repeat(`<X:note>v</X:note>`, count-1) + `<X:note>last</X:note>`)
}

// Repeating a property in one PROPPATCH costs no statement beyond setting it
// once, at the limit and with the limit off, and leaves the last value.
func TestPostgres_RepeatedPropertyIsWrittenOnce(t *testing.T) {
	f := newPropertyUpdateFixture(t)
	statements := func(limit, count int) int {
		t.Helper()
		h := f.server(limit)
		f.queries.reset()
		rr := serveDirectAs(h, f.owner, "PROPPATCH", f.calendar+"/", "", repeatedNote(count))
		used := f.queries.count()
		assertUpdated(t, rr, f.calendar+"/", qn("urn:x", "note"))
		if got := f.stored(t)["note"]; got != "last" {
			t.Fatalf("stored after %d instructions = %q, want the last value", count, got)
		}
		return used
	}
	statements(math.MaxInt, 1) // The property exists for every count below.
	once := statements(math.MaxInt, 1)
	for name, used := range map[string]int{
		"up to the default limit":   statements(0, defaultMaxRequestedProperties),
		"8,000 times, no limit set": statements(math.MaxInt, 8000),
	} {
		if used != once {
			t.Errorf("a property repeated %s took %d statements, want the %d of setting it once: %s", name, used, once, f.queries.summary())
		}
	}
}

// RFC 4918 §9.2: instructions are applied in document order, so the last one
// naming a property decides it.
func TestPostgres_LastInstructionDecidesAProperty(t *testing.T) {
	f := newPropertyUpdateFixture(t)
	const set, remove = `<D:set><D:prop><X:note>v</X:note></D:prop></D:set>`, `<D:remove><D:prop><X:note/></D:prop></D:remove>`
	for _, tc := range []struct {
		name, instructions string
		want               bool
	}{
		{"set then remove", set + remove, false},
		{"remove then set", remove + set, true},
		{"set, remove, set", set + remove + set, true},
		{"remove, set, remove", remove + set + remove, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(f.server(0), f.owner, "PROPPATCH", f.calendar+"/", "", languageUpdate(tc.instructions))
			assertUpdated(t, rr, f.calendar+"/", qn("urn:x", "note"))
			if value, found := f.stored(t)["note"]; found != tc.want {
				t.Errorf("stored note = %q, %v; want stored = %v", value, found, tc.want)
			}
		})
	}
}

// An instruction that cannot be applied fails the update though a later one
// for the same property could be.
func TestPostgres_EarlierInvalidInstructionStillFailsTheUpdate(t *testing.T) {
	f := newPropertyUpdateFixture(t)
	for _, tc := range []struct{ name, properties, failed, dependent string }{
		{"display name", `<D:displayname/><D:displayname>Valid</D:displayname><X:note>v</X:note>`, "displayname", "note"},
		{"dead property", `<X:note xml:lang="de_DE">a</X:note><X:note>b</X:note><X:beside/>`, "note", "beside"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(f.server(0), f.owner, "PROPPATCH", f.calendar+"/", "", languageSet(tc.properties))
			response := decodeMultistatus(t, rr).responseForHref(t, f.calendar+"/")
			failed := qn("urn:x", tc.failed)
			if tc.failed == "displayname" {
				failed = davQN(tc.failed)
			}
			response.assertPropstatNames(t, http.StatusConflict, failed)
			response.assertPropStatus(t, qn("urn:x", tc.dependent), http.StatusFailedDependency)
			if stored := f.stored(t); len(stored) != 0 {
				t.Errorf("stored %v after the refused update", stored)
			}
		})
	}
}

// Every instruction counts against the limit, repeats and removals included.
// A body past it is refused with 413 before any dead-property statement; one
// at it is applied.
func TestPostgres_ProppatchInstructionLimit(t *testing.T) {
	f := newPropertyUpdateFixture(t)
	h := f.server(4)
	const three = `<D:set><D:prop><X:note>a</X:note><X:note>b</X:note></D:prop></D:set><D:set><D:prop><X:note>c</X:note></D:prop></D:set>`
	const removal = `<D:remove><D:prop><X:note/></D:prop></D:remove>`
	const last = `<D:set><D:prop><X:note>last</X:note></D:prop></D:set>`

	f.queries.reset()
	rr := serveDirectAs(h, f.owner, "PROPPATCH", f.calendar+"/", "", languageUpdate(three+removal+last))
	if rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("PROPPATCH past the limit = %d, want 413: %s", rr.Code, rr.Body.String())
	}
	if used := f.queries.summary(); strings.Contains(used, "dav_dead_properties") {
		t.Errorf("refused PROPPATCH reached the dead properties: %s", used)
	}
	if stored := f.stored(t); len(stored) != 0 {
		t.Errorf("stored %v after the refused PROPPATCH", stored)
	}

	rr = serveDirectAs(h, f.owner, "PROPPATCH", f.calendar+"/", "", languageUpdate(three+last))
	assertUpdated(t, rr, f.calendar+"/", qn("urn:x", "note"))
	if got := f.stored(t)["note"]; got != "last" {
		t.Errorf("stored note = %q at the limit, want %q", got, "last")
	}
}

// What refuses a PROPPATCH before its body is read does so whatever the body
// carries.
func TestPostgres_InstructionLimitFollowsAccessLocksAndPreconditions(t *testing.T) {
	f := newIdentityFixture(t)
	past := repeatedNote(defaultMaxRequestedProperties + 1)
	target := f.calendarPath + "/"
	if rr := f.do(f.owner, "PROPPATCH", target, past); rr.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("PROPPATCH past the limit = %d, want 413", rr.Code)
	}
	if rr := f.do(f.stranger, "PROPPATCH", target, past); rr.Code != http.StatusNotFound && rr.Code != http.StatusForbidden {
		t.Errorf("PROPPATCH by a stranger = %d, want it refused for access", rr.Code)
	}
	if rr := f.do(f.owner, "PROPPATCH", target, past, "If-Match", `"stale"`); rr.Code != http.StatusPreconditionFailed {
		t.Errorf("PROPPATCH with a stale If-Match = %d, want 412", rr.Code)
	}
	lock := `<D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
	if rr := f.do(f.owner, "LOCK", target, lock, "Depth", "0"); rr.Code != http.StatusOK {
		t.Fatalf("LOCK = %d: %s", rr.Code, rr.Body.String())
	}
	if rr := f.do(f.owner, "PROPPATCH", target, past); rr.Code != http.StatusLocked {
		t.Errorf("PROPPATCH of a locked calendar = %d, want 423", rr.Code)
	}
}

// MKCALENDAR and an extended MKCOL are held to the same limit: 413 past it,
// creating nothing, and applied at it.
func TestPostgres_CollectionCreationInstructionLimit(t *testing.T) {
	f := newPropertyUpdateFixture(t)
	h := f.server(4)
	const name = `<D:displayname>n</D:displayname>`
	mkcalendar := func(count int) string {
		return `<C:mkcalendar ` + languageTestNamespaces + `><D:set><D:prop>` + strings.Repeat(name, count) + `</D:prop></D:set></C:mkcalendar>`
	}
	// DAV:resourcetype is one of the properties an extended MKCOL sets.
	mkcol := func(count int) string { return languageMkcol("", strings.Repeat(name, count-1)) }
	for _, tc := range []struct {
		method, target string
		body           func(int) string
	}{
		{"MKCALENDAR", "/dav/calendars/new/", mkcalendar},
		{"MKCOL", "/dav/addressbooks/new/", mkcol},
	} {
		t.Run(tc.method, func(t *testing.T) {
			if rr := serveDirectAs(h, f.owner, tc.method, tc.target, "", tc.body(5)); rr.Code != http.StatusRequestEntityTooLarge {
				t.Fatalf("past the limit = %d, want 413: %s", rr.Code, rr.Body.String())
			}
			// 201 rather than 405 also shows the refused request created nothing.
			if rr := serveDirectAs(h, f.owner, tc.method, tc.target, "", tc.body(4)); rr.Code != http.StatusCreated {
				t.Fatalf("at the limit = %d, want 201: %s", rr.Code, rr.Body.String())
			}
		})
	}
}
