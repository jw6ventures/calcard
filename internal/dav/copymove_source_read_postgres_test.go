package dav

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// moveReadKind is one kind of member the source-read rule applies to.
type moveReadKind struct {
	name   string
	prefix string
	// unbindRefusal answers a caller who may read the collection but not
	// unbind its members.
	unbindRefusal int
	create        func(t *testing.T, db *store.Store, userID int64, name string) int64
	put           func(t *testing.T, db *store.Store, collectionID int64, uid, name string)
	ctag          func(t *testing.T, db *store.Store, collectionID int64) int64
	// beforeTransfer runs hook once, after the MOVE is authorized and before
	// its transaction starts.
	beforeTransfer func(db *store.Store, hook func())
}

type hookedEventRepo struct {
	store.EventRepository
	once *sync.Once
	hook func()
}

func (r hookedEventRepo) GetByUID(ctx context.Context, calendarID int64, uid string) (*store.Event, error) {
	r.once.Do(r.hook)
	return r.EventRepository.GetByUID(ctx, calendarID, uid)
}

type hookedContactRepo struct {
	store.ContactRepository
	once *sync.Once
	hook func()
}

func (r hookedContactRepo) GetByUID(ctx context.Context, bookID int64, uid string) (*store.Contact, error) {
	r.once.Do(r.hook)
	return r.ContactRepository.GetByUID(ctx, bookID, uid)
}

func moveReadKinds() []moveReadKind {
	return []moveReadKind{
		{
			name: "event", prefix: calendarPrefix, unbindRefusal: http.StatusNotFound,
			create: func(t *testing.T, db *store.Store, userID int64, name string) int64 {
				t.Helper()
				cal, err := db.Calendars.Create(t.Context(), store.Calendar{UserID: userID, Name: name})
				if err != nil {
					t.Fatalf("create calendar: %v", err)
				}
				return cal.ID
			},
			put: func(t *testing.T, db *store.Store, id int64, uid, name string) {
				t.Helper()
				if _, err := db.Events.Upsert(t.Context(), store.Event{CalendarID: id, UID: uid, ResourceName: name, RawICAL: buildCalendarObject(buildVEvent(uid)), ETag: "etag-" + name}); err != nil {
					t.Fatalf("store event: %v", err)
				}
			},
			ctag: func(t *testing.T, db *store.Store, id int64) int64 {
				t.Helper()
				cal, err := db.Calendars.GetByID(t.Context(), id)
				if err != nil || cal == nil {
					t.Fatalf("load calendar: %v, %v", cal, err)
				}
				return cal.CTag
			},
			beforeTransfer: func(db *store.Store, hook func()) {
				db.Events = hookedEventRepo{EventRepository: db.Events, once: &sync.Once{}, hook: hook}
			},
		},
		{
			name: "contact", prefix: addressBookPrefix, unbindRefusal: http.StatusForbidden,
			create: func(t *testing.T, db *store.Store, userID int64, name string) int64 {
				t.Helper()
				book, err := db.AddressBooks.Create(t.Context(), store.AddressBook{UserID: userID, Name: name})
				if err != nil {
					t.Fatalf("create address book: %v", err)
				}
				return book.ID
			},
			put: func(t *testing.T, db *store.Store, id int64, uid, name string) {
				t.Helper()
				if _, err := db.Contacts.Upsert(t.Context(), store.Contact{AddressBookID: id, UID: uid, ResourceName: name, RawVCard: buildVCard("3.0", "UID:"+uid, "FN:"+uid), ETag: "etag-" + name}); err != nil {
					t.Fatalf("store contact: %v", err)
				}
			},
			ctag: func(t *testing.T, db *store.Store, id int64) int64 {
				t.Helper()
				book, err := db.AddressBooks.GetByID(t.Context(), id)
				if err != nil || book == nil {
					t.Fatalf("load address book: %v, %v", book, err)
				}
				return book.CTag
			},
			beforeTransfer: func(db *store.Store, hook func()) {
				db.Contacts = hookedContactRepo{ContactRepository: db.Contacts, once: &sync.Once{}, hook: hook}
			},
		},
	}
}

// moveReadFixture is the member "secret" of the owner's collection source, and
// the caller's own collection destination.
type moveReadFixture struct {
	t                   *testing.T
	kind                moveReadKind
	db                  *store.Store
	owner, caller       *store.User
	source, destination int64
}

func newMoveReadFixture(t *testing.T, kind moveReadKind) *moveReadFixture {
	t.Helper()
	db := newDAVPostgresStore(t)
	f := &moveReadFixture{t: t, kind: kind, db: db}
	for name, user := range map[string]**store.User{"owner": &f.owner, "caller": &f.caller} {
		created, err := db.Users.UpsertOAuthUser(t.Context(), name, name+"@example.test", name, name)
		if err != nil {
			t.Fatalf("create user: %v", err)
		}
		*user = created
	}
	f.source = kind.create(t, db, f.owner.ID, "Source")
	f.destination = kind.create(t, db, f.caller.ID, "Destination")
	kind.put(t, db, f.source, "secret", "secret")
	return f
}

func (f *moveReadFixture) path(collectionID int64, name string) string {
	return fmt.Sprintf("%s/%d/%s", f.kind.prefix, collectionID, name)
}

// setACL replaces the caller's entries on path; a privilege starting with "-"
// is denied.
func (f *moveReadFixture) setACL(path string, privileges ...string) {
	f.t.Helper()
	var entries []store.ACLEntry
	for _, privilege := range privileges {
		name, denied := strings.CutPrefix(privilege, "-")
		entries = append(entries, store.ACLEntry{ResourcePath: path, PrincipalHref: fmt.Sprintf("/dav/principals/%d/", f.caller.ID), IsGrant: !denied, Privilege: name})
	}
	if err := f.db.ACLEntries.SetACL(f.t.Context(), path, entries); err != nil {
		f.t.Fatalf("set ACL of %s: %v", path, err)
	}
}

func (f *moveReadFixture) grant(collection, member []string) {
	f.t.Helper()
	f.setACL(fmt.Sprintf("%s/%d", f.kind.prefix, f.source), collection...)
	if member != nil {
		f.setACL(f.path(f.source, "secret"), member...)
	}
}

func (f *moveReadFixture) lockSource() {
	f.t.Helper()
	if _, err := f.db.Locks.Create(f.t.Context(), *exclusiveWriteLock("opaquelocktoken:source", f.path(f.source, "secret"), f.owner.ID)); err != nil {
		f.t.Fatalf("lock source: %v", err)
	}
}

func (f *moveReadFixture) move(name, destination string, header map[string]string) *httptest.ResponseRecorder {
	req := newCopyMoveRequest("MOVE", f.path(f.source, name), destination, f.caller)
	for key, value := range header {
		req.Header.Set(key, value)
	}
	return serve(NewDavServer(Options{Store: f.db}), nil, req)
}

// moveReadState is what a refused MOVE must leave as it was.
type moveReadState struct {
	Source, Destination         string
	SourceCTag, DestinationCTag int64
	ACL                         []store.ACLEntry
	Locks                       []store.Lock
}

func (f *moveReadFixture) state() moveReadState {
	f.t.Helper()
	h := NewDavServer(Options{Store: f.db})
	get := func(user *store.User, path string) string {
		rr := serveDirectAs(h, user, http.MethodGet, path, "", "")
		return fmt.Sprintf("%d %s %s", rr.Code, rr.Header().Get("ETag"), rr.Body.String())
	}
	sourcePath := f.path(f.source, "secret")
	entries, err := f.db.ACLEntries.ListByResource(f.t.Context(), sourcePath)
	if err != nil {
		f.t.Fatalf("list ACL: %v", err)
	}
	locks, err := f.db.Locks.ListByResource(f.t.Context(), sourcePath)
	if err != nil {
		f.t.Fatalf("list locks: %v", err)
	}
	return moveReadState{
		Source:          get(f.owner, sourcePath),
		Destination:     get(f.caller, f.path(f.destination, "moved")),
		SourceCTag:      f.kind.ctag(f.t, f.db, f.source),
		DestinationCTag: f.kind.ctag(f.t, f.db, f.destination),
		ACL:             entries,
		Locks:           locks,
	}
}

func forEachMoveReadKind(t *testing.T, run func(t *testing.T, kind moveReadKind)) {
	for _, kind := range moveReadKinds() {
		t.Run(kind.name, func(t *testing.T) { run(t, kind) })
	}
}

func TestPostgres_MoveToAnotherCollectionRequiresSourceRead(t *testing.T) {
	tests := []struct {
		name               string
		collection, member []string
		// want is the MOVE's status; 0 is the kind's refusal of a caller
		// without unbind.
		want int
	}{
		{name: "unbind only", collection: []string{"unbind"}, want: http.StatusNotFound},
		{name: "free-busy and unbind", collection: []string{"read-free-busy", "unbind"}, want: http.StatusNotFound},
		{name: "write without read", collection: []string{"write"}, want: http.StatusNotFound},
		{name: "member denies read", collection: []string{"read", "write"}, member: []string{"-read"}, want: http.StatusNotFound},
		{name: "member denies all", collection: []string{"read", "write"}, member: []string{"-all"}, want: http.StatusNotFound},
		{name: "read and unbind", collection: []string{"read", "unbind"}, want: http.StatusCreated},
		{name: "read and write", collection: []string{"read", "write"}, want: http.StatusCreated},
		{name: "member grants read", collection: []string{"unbind"}, member: []string{"read"}, want: http.StatusCreated},
		{name: "read only", collection: []string{"read"}},
		{name: "no grant", want: http.StatusNotFound},
	}
	forEachMoveReadKind(t, func(t *testing.T, kind moveReadKind) {
		for _, tt := range tests {
			if kind.prefix != calendarPrefix && tt.name == "free-busy and unbind" {
				continue
			}
			t.Run(tt.name, func(t *testing.T) {
				want := tt.want
				if want == 0 {
					want = kind.unbindRefusal
				}
				f := newMoveReadFixture(t, kind)
				f.grant(tt.collection, tt.member)
				before := f.state()

				rr := f.move("secret", f.path(f.destination, "moved"), nil)

				if rr.Code != want {
					t.Fatalf("MOVE = %d, want %d: %s", rr.Code, want, rr.Body.String())
				}
				if want == http.StatusNotFound && (strings.Contains(rr.Body.String(), "need-privileges") || strings.Contains(rr.Body.String(), "secret")) {
					t.Errorf("404 discloses the source: %s", rr.Body.String())
				}
				after := f.state()
				if want != http.StatusCreated {
					if !reflect.DeepEqual(after, before) {
						t.Errorf("refused MOVE changed state:\n got %+v\nwant %+v", after, before)
					}
					return
				}
				if !strings.HasPrefix(after.Source, "404 ") || after.Destination != before.Source {
					t.Errorf("after MOVE source = %q, destination = %q, want destination %q", after.Source, after.Destination, before.Source)
				}
			})
		}
	})
}

func TestPostgres_MoveRefusedForUnreadableSourceKeepsOverwrittenMember(t *testing.T) {
	forEachMoveReadKind(t, func(t *testing.T, kind moveReadKind) {
		f := newMoveReadFixture(t, kind)
		f.grant([]string{"read", "write"}, []string{"-read"})
		kind.put(t, f.db, f.destination, "existing", "moved")
		f.lockSource()
		before := f.state()

		rr := f.move("secret", f.path(f.destination, "moved"), map[string]string{"Overwrite": "T"})

		if rr.Code != http.StatusNotFound {
			t.Fatalf("MOVE = %d, want 404: %s", rr.Code, rr.Body.String())
		}
		if len(before.Locks) != 1 || !strings.HasPrefix(before.Destination, "200 ") {
			t.Fatalf("fixture has no source lock or destination member: %+v", before)
		}
		if after := f.state(); !reflect.DeepEqual(after, before) {
			t.Errorf("refused MOVE changed state:\n got %+v\nwant %+v", after, before)
		}
	})
}

// A caller who may not read the source cannot tell it from a name that holds
// nothing, whatever else would refuse the MOVE.
func TestPostgres_MoveAnswersUnreadableSourceAsAbsent(t *testing.T) {
	access := []struct {
		name               string
		collection, member []string
	}{
		{name: "unbind only", collection: []string{"unbind"}},
		{name: "member denies read", collection: []string{"read", "write"}, member: []string{"-read"}},
		{name: "member denies all", collection: []string{"read", "write"}, member: []string{"-all"}},
		{name: "member denies read without unbind", collection: []string{"read"}, member: []string{"-read"}},
		{name: "member denies all without unbind", collection: []string{"read"}, member: []string{"-all"}},
		{name: "member grants write alone", member: []string{"write"}},
		{name: "member grants unbind and collection denies all", collection: []string{"-all"}, member: []string{"unbind"}},
		{name: "no grant"},
	}
	requests := []struct {
		name        string
		destination func(f *moveReadFixture) string
		header      map[string]string
	}{
		{name: "plain"},
		{name: "failing If-Match", header: map[string]string{"If-Match": `"stale"`}},
		{name: "matching If-None-Match", header: map[string]string{"If-None-Match": `"etag-secret"`}},
		{name: "existing destination without overwrite", header: map[string]string{"Overwrite": "F"},
			destination: func(f *moveReadFixture) string { return f.path(f.destination, "existing") }},
		{name: "destination the caller cannot write",
			destination: func(f *moveReadFixture) string { return f.path(f.kind.create(f.t, f.db, f.owner.ID, "Other"), "moved") }},
		{name: "unresolvable destination",
			destination: func(f *moveReadFixture) string { return f.kind.prefix + "/no-such-collection/moved" }},
		{name: "destination outside the collections",
			destination: func(*moveReadFixture) string { return "/dav/principals/moved" }},
	}
	forEachMoveReadKind(t, func(t *testing.T, kind moveReadKind) {
		for _, a := range access {
			t.Run(a.name, func(t *testing.T) {
				f := newMoveReadFixture(t, kind)
				f.grant(a.collection, a.member)
				// The destination also holds the source's UID, a conflict only
				// the loaded source can reveal.
				kind.put(t, f.db, f.destination, "secret", "existing")
				for _, locked := range []bool{false, true} {
					if locked {
						f.lockSource()
					}
					for _, request := range requests {
						destination := f.path(f.destination, "moved")
						if request.destination != nil && !(locked && request.name == "destination the caller cannot write") {
							destination = request.destination(f)
						}
						unreadable := f.move("secret", destination, request.header)
						absent := f.move("absent", destination, request.header)
						if unreadable.Code != absent.Code || unreadable.Body.String() != absent.Body.String() || !reflect.DeepEqual(unreadable.Header(), absent.Header()) {
							t.Errorf("%s (locked %v): unreadable source = %d %v %q, absent = %d %v %q", request.name, locked,
								unreadable.Code, unreadable.Header(), unreadable.Body.String(), absent.Code, absent.Header(), absent.Body.String())
						}
					}
				}
			})
		}
	})
}

// The answer depends on the collection's ACL alone, whatever the unreadable
// source's own ACL grants or denies.
func TestPostgres_MoveConcealsUnreadableSourceUnderEveryACL(t *testing.T) {
	collections := [][]string{nil, {"-all"}, {"read"}, {"-read", "write"}, {"write"}, {"bind"}, {"unbind"}, {"read", "unbind"}, {"read", "write"}, {"-unbind", "read", "write"}}
	members := [][]string{nil, {"-all"}, {"-read"}, {"-write"}, {"write"}, {"-read", "write"}, {"-read", "all"}, {"write-content"}, {"write-properties"}, {"bind"}, {"unbind"}, {"-read", "unbind"}}
	forEachMoveReadKind(t, func(t *testing.T, kind moveReadKind) {
		f := newMoveReadFixture(t, kind)
		f.lockSource()
		h := NewDavServer(Options{Store: f.db})
		destination := f.path(f.destination, "moved")
		compared := 0
		for _, collection := range collections {
			for _, member := range members {
				f.grant(collection, nil)
				f.setACL(f.path(f.source, "secret"), member...)
				if serveDirectAs(h, f.caller, http.MethodGet, f.path(f.source, "secret"), "", "").Code == http.StatusOK {
					continue
				}
				compared++
				unreadable, absent := f.move("secret", destination, nil), f.move("absent", destination, nil)
				if unreadable.Code != absent.Code || unreadable.Body.String() != absent.Body.String() || !reflect.DeepEqual(unreadable.Header(), absent.Header()) {
					t.Errorf("collection %v, member %v: unreadable source = %d %q, absent = %d %q", collection, member,
						unreadable.Code, unreadable.Body.String(), absent.Code, absent.Body.String())
				}
			}
		}
		if compared < len(members) {
			t.Fatalf("compared %d unreadable sources, want at least %d", compared, len(members))
		}
	})
}

func TestPostgres_RenameWithinCollectionDoesNotRequireSourceRead(t *testing.T) {
	forEachMoveReadKind(t, func(t *testing.T, kind moveReadKind) {
		for _, overwrite := range []bool{false, true} {
			t.Run(fmt.Sprintf("overwrite %v", overwrite), func(t *testing.T) {
				f := newMoveReadFixture(t, kind)
				f.grant([]string{"bind", "unbind"}, nil)
				want := http.StatusCreated
				if overwrite {
					kind.put(t, f.db, f.source, "replaced", "renamed")
					want = http.StatusNoContent
				}
				before := f.state()

				rr := f.move("secret", f.path(f.source, "renamed"), nil)

				if rr.Code != want {
					t.Fatalf("rename = %d, want %d: %s", rr.Code, want, rr.Body.String())
				}
				renamed := serveDirectAs(NewDavServer(Options{Store: f.db}), f.owner, http.MethodGet, f.path(f.source, "renamed"), "", "")
				if got := fmt.Sprintf("%d %s %s", renamed.Code, renamed.Header().Get("ETag"), renamed.Body.String()); got != before.Source {
					t.Errorf("renamed member = %q, want %q", got, before.Source)
				}
				if after := f.state(); !strings.HasPrefix(after.Source, "404 ") {
					t.Errorf("rename kept the source: %q", after.Source)
				}
			})
		}
	})
}

// A rename within the collection is refused as it was before a move out of it
// needed DAV:read, and before the destination is looked at.
func TestPostgres_RefusedRenameWithinCollectionKeepsItsAnswer(t *testing.T) {
	tests := []struct {
		name               string
		collection, member []string
		status             map[string]int
		body               map[string]string
	}{
		{name: "member denies all without unbind", collection: []string{"read"}, member: []string{"-all"},
			status: map[string]int{"event": http.StatusNotFound, "contact": http.StatusNotFound},
			body:   map[string]string{"event": "source not found\n", "contact": "not found\n"}},
		{name: "member denies all", collection: []string{"read", "write"}, member: []string{"-all"},
			status: map[string]int{"event": http.StatusNotFound, "contact": http.StatusNotFound},
			body:   map[string]string{"event": "source not found\n", "contact": "not found\n"}},
		{name: "member denies read without unbind", collection: []string{"read", "write-content"}, member: []string{"-read"},
			status: map[string]int{"event": http.StatusNotFound, "contact": http.StatusForbidden},
			body:   map[string]string{"event": "not found\n", "contact": "<D:unbind/>"}},
		{name: "no grant",
			status: map[string]int{"event": http.StatusNotFound, "contact": http.StatusNotFound},
			body:   map[string]string{"event": "not found\n", "contact": "not found\n"}},
	}
	forEachMoveReadKind(t, func(t *testing.T, kind moveReadKind) {
		for _, tt := range tests {
			for _, existingTarget := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/existing target %v", tt.name, existingTarget), func(t *testing.T) {
					f := newMoveReadFixture(t, kind)
					f.grant(tt.collection, tt.member)
					if existingTarget {
						kind.put(t, f.db, f.source, "target", "renamed")
					}
					before := f.state()

					rr := f.move("secret", f.path(f.source, "renamed"), nil)

					wantStatus, wantBody := tt.status[kind.name], tt.body[kind.name]
					bodyMatches := rr.Body.String() == wantBody
					if wantStatus == http.StatusForbidden {
						bodyMatches = strings.Contains(rr.Body.String(), wantBody)
					}
					if rr.Code != wantStatus || !bodyMatches {
						t.Errorf("rename = %d %q, want %d %q", rr.Code, rr.Body.String(), wantStatus, wantBody)
					}
					if after := f.state(); !reflect.DeepEqual(after, before) {
						t.Errorf("refused rename changed state:\n got %+v\nwant %+v", after, before)
					}
				})
			}
		}
	})
}

func TestPostgres_MoveReauthorizesSourceReadRevokedInFlight(t *testing.T) {
	forEachMoveReadKind(t, func(t *testing.T, kind moveReadKind) {
		f := newMoveReadFixture(t, kind)
		f.grant([]string{"read", "unbind"}, nil)
		revoked := false
		var before moveReadState
		kind.beforeTransfer(f.db, func() {
			revoked = true
			f.setACL(f.path(f.source, "secret"), "-read")
			before = f.state()
		})

		rr := f.move("secret", f.path(f.destination, "moved"), nil)

		if !revoked {
			t.Fatal("read was never revoked during the MOVE")
		}
		if rr.Code != http.StatusNotFound {
			t.Fatalf("MOVE = %d, want 404 on the revoked read: %s", rr.Code, rr.Body.String())
		}
		if after := f.state(); !reflect.DeepEqual(after, before) {
			t.Errorf("refused MOVE changed state:\n got %+v\nwant %+v", after, before)
		}
	})
}
