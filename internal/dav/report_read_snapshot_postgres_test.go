package dav

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// memberDecisionMutation runs mutate once, on a connection of its own, right
// after the first ACL read naming member -- the read a REPORT or GET decides
// the member on, which falls after its metadata read and before its body read.
type memberDecisionMutation struct {
	store.ACLRepository
	member string
	mutate func() error
	err    error
	fired  bool
}

func (r *memberDecisionMutation) after(paths []string) error {
	if !slices.Contains(paths, r.member) {
		return nil
	}
	// The change's own requests read ACL entries through this repository
	// too; only the first read fires it.
	if r.fired {
		return nil
	}
	r.fired = true
	r.err = r.mutate()
	return r.err
}

func (r *memberDecisionMutation) ListByResource(ctx context.Context, path string) ([]store.ACLEntry, error) {
	entries, err := r.ACLRepository.ListByResource(ctx, path)
	if err == nil {
		err = r.after([]string{path})
	}
	return entries, err
}

func (r *memberDecisionMutation) ListByResources(ctx context.Context, paths []string) ([]store.ACLEntry, error) {
	entries, err := r.ACLRepository.ListByResources(ctx, paths)
	if err == nil {
		err = r.after(paths)
	}
	return entries, err
}

func (r *memberDecisionMutation) ListByLeadingResources(ctx context.Context, paths []string, maxEntries int) (store.LeadingACLEntries, error) {
	return leadingACLEntries(ctx, r.ListByResources, paths, maxEntries)
}

func (r *memberDecisionMutation) ListByResourcesAndPrincipals(ctx context.Context, paths, principals []string) ([]store.ACLEntry, error) {
	entries, err := r.ACLRepository.ListByResourcesAndPrincipals(ctx, paths, principals)
	if err == nil {
		err = r.after(paths)
	}
	return entries, err
}

// snapshotFixture is an owner's calendar and address book, each holding a
// member "a" the delegate may read ("Readable") and a member "d" an entry on
// it denies the delegate ("Secret"), the delegate granted read on both
// collections by their only grant.
type snapshotFixture struct {
	db                *store.Store
	h                 *DavServer
	owner, delegate   *store.User
	calRoot, bookRoot string
}

func newSnapshotFixture(t *testing.T) snapshotFixture {
	t.Helper()
	db := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	delegate, err := db.Users.UpsertOAuthUser(ctx, "delegate", "delegate@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := db.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Owner"})
	if err != nil {
		t.Fatal(err)
	}
	book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Owner"})
	if err != nil {
		t.Fatal(err)
	}
	f := snapshotFixture{
		db: db, h: NewDavServer(Options{Store: db}), owner: owner, delegate: delegate,
		calRoot:  fmt.Sprintf("/dav/calendars/%d", cal.ID),
		bookRoot: fmt.Sprintf("/dav/addressbooks/%d", book.ID),
	}
	for name, summary := range map[string]string{"a": "Readable", "d": "Secret"} {
		f.putEvent(t, name, summary)
		f.putContact(t, name, summary)
	}
	principal := acl.PrincipalHref(delegate.ID)
	for _, root := range []string{f.calRoot, f.bookRoot} {
		if err := db.ACLEntries.SetACL(ctx, root, []store.ACLEntry{{PrincipalHref: principal, IsGrant: true, Privilege: "read"}}); err != nil {
			t.Fatal(err)
		}
		if err := db.ACLEntries.SetACL(ctx, objectStatePath(root, "d"), []store.ACLEntry{{PrincipalHref: principal, IsGrant: false, Privilege: "read"}}); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

func (f snapshotFixture) serve(ctx context.Context, user *store.User, method, target, contentType, body string, header map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, target, strings.NewReader(body))
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	rr := httptest.NewRecorder()
	f.h.ServeHTTP(rr, req.WithContext(auth.WithUser(ctx, user)))
	return rr
}

func snapshotEventBody(name, summary string) string {
	return fmt.Sprintf("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:%s\r\nSUMMARY:%s\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T100000Z\r\nDTEND:20260101T110000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n", name, summary)
}

func snapshotCardBody(name, summary string) string {
	return fmt.Sprintf("BEGIN:VCARD\r\nVERSION:3.0\r\nUID:%s\r\nFN:%s\r\nN:%s;;;;\r\nEND:VCARD\r\n", name, summary, summary)
}

func (f snapshotFixture) putEvent(t *testing.T, name, summary string) {
	t.Helper()
	if rr := f.serve(t.Context(), f.owner, http.MethodPut, f.calRoot+"/"+name+".ics", "text/calendar", snapshotEventBody(name, summary), nil); rr.Code >= 300 {
		t.Fatalf("PUT event %s = %d: %s", name, rr.Code, rr.Body.String())
	}
}

func (f snapshotFixture) putContact(t *testing.T, name, summary string) {
	t.Helper()
	if rr := f.serve(t.Context(), f.owner, http.MethodPut, f.bookRoot+"/"+name+".vcf", "text/vcard", snapshotCardBody(name, summary), nil); rr.Code >= 300 {
		t.Fatalf("PUT contact %s = %d: %s", name, rr.Code, rr.Body.String())
	}
}

// snapshotRead is one read request of a member "a" of the collection at root.
type snapshotRead struct {
	name          string
	book          bool
	method        string
	target, depth string
	body          func(root string) string
	wantStatus    int
}

var snapshotReads = []snapshotRead{
	{name: "calendar-query", method: "REPORT", depth: "1", wantStatus: http.StatusMultiStatus, body: func(string) string {
		return `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter>
</C:calendar-query>`
	}},
	{name: "calendar-multiget", method: "REPORT", depth: "1", wantStatus: http.StatusMultiStatus, body: func(root string) string {
		return `<?xml version="1.0" encoding="utf-8"?>
<C:calendar-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">
  <D:prop><D:getetag/><C:calendar-data/></D:prop>
  <D:href>` + root + `/a.ics</D:href>
</C:calendar-multiget>`
	}},
	{name: "calendar sync-collection", method: "REPORT", wantStatus: http.StatusMultiStatus, body: func(string) string {
		return initialSyncBody(`<D:getetag/><C:calendar-data/>`, "")
	}},
	{name: "calendar GET", method: http.MethodGet, target: "/a.ics", wantStatus: http.StatusOK},
	{name: "addressbook-query", book: true, method: "REPORT", depth: "1", wantStatus: http.StatusMultiStatus, body: func(string) string {
		return `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-query xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <card:filter><card:prop-filter name="FN"/></card:filter>
</card:addressbook-query>`
	}},
	{name: "addressbook-multiget", book: true, method: "REPORT", depth: "0", wantStatus: http.StatusMultiStatus, body: func(root string) string {
		return `<?xml version="1.0" encoding="utf-8"?>
<card:addressbook-multiget xmlns:card="urn:ietf:params:xml:ns:carddav" xmlns:D="DAV:">
  <D:prop><D:getetag/><card:address-data/></D:prop>
  <D:href>` + root + `/a.vcf</D:href>
</card:addressbook-multiget>`
	}},
	{name: "address book sync-collection", book: true, method: "REPORT", wantStatus: http.StatusMultiStatus, body: func(string) string {
		return initialSyncBody(`<D:getetag/><card:address-data/>`, "")
	}},
	{name: "address book GET", book: true, method: http.MethodGet, target: "/a.vcf", wantStatus: http.StatusOK},
}

// run serves read as the delegate with change made, by the owner on other
// connections, between the read's decision on member a and its body read.
func (read snapshotRead) run(t *testing.T, f snapshotFixture, change func(root string) error) string {
	t.Helper()
	root := f.calRoot
	if read.book {
		root = f.bookRoot
	}
	hook := &memberDecisionMutation{ACLRepository: f.db.ACLEntries, member: objectStatePath(root, "a"), mutate: func() error { return change(root) }}
	f.db.ACLEntries = hook
	f.h = NewDavServer(Options{Store: f.db})
	target, body := root+"/", ""
	if read.target != "" {
		target = root + read.target
	}
	if read.body != nil {
		body = read.body(root)
	}
	var header map[string]string
	if read.depth != "" {
		header = map[string]string{"Depth": read.depth}
	}
	rr := f.serve(t.Context(), f.delegate, read.method, target, "application/xml", body, header)
	if !hook.fired {
		t.Fatal("the read never decided member a, so the change never fell inside it")
	}
	if hook.err != nil {
		t.Fatalf("the concurrent change failed: %v", hook.err)
	}
	if rr.Code != read.wantStatus {
		t.Fatalf("status = %d, want %d: %s", rr.Code, read.wantStatus, rr.Body.String())
	}
	return rr.Body.String()
}

// Every read a DAV read request makes runs in one read-only snapshot, so an
// owner's MOVE of a read-denied member onto a readable one's name, landing
// between the request's decision on the readable member and its body read,
// is invisible to the whole request: the answer is the readable member as
// the snapshot holds it, never the denied member's data under the readable
// one's authorization.
func TestPostgres_ReadAnswersFromOneSnapshotAcrossAConcurrentMove(t *testing.T) {
	for _, read := range snapshotReads {
		t.Run(read.name, func(t *testing.T) {
			f := newSnapshotFixture(t)
			body := read.run(t, f, func(root string) error {
				ext := ".ics"
				if read.book {
					ext = ".vcf"
				}
				rr := f.serve(context.Background(), f.owner, "MOVE", root+"/d"+ext, "", "", map[string]string{
					"Destination": root + "/a" + ext, "Overwrite": "T",
				})
				if rr.Code >= 300 {
					return fmt.Errorf("MOVE = %d: %s", rr.Code, rr.Body.String())
				}
				return nil
			})
			if strings.Contains(body, "Secret") {
				t.Fatalf("the read sent the denied member moved under the readable one's name:\n%s", body)
			}
			if !strings.Contains(body, "Readable") {
				t.Fatalf("the read did not answer the readable member as its snapshot holds it:\n%s", body)
			}
		})
	}
}

// A revocation of the delegate's last grant, landing with a rewrite of the
// member between the request's decision and its body read, is likewise
// invisible to the request: it answers the member as the snapshot that
// granted it holds it -- consistent with that grant -- and never the
// rewritten body the revoked grant no longer covers.
func TestPostgres_ReadAnswersFromOneSnapshotAcrossARevocationOfTheLastGrant(t *testing.T) {
	for _, read := range snapshotReads {
		t.Run(read.name, func(t *testing.T) {
			f := newSnapshotFixture(t)
			body := read.run(t, f, func(root string) error {
				ctx := context.Background()
				var rr *httptest.ResponseRecorder
				if read.book {
					rr = f.serve(ctx, f.owner, http.MethodPut, root+"/a.vcf", "text/vcard", snapshotCardBody("a", "Rewritten"), nil)
				} else {
					rr = f.serve(ctx, f.owner, http.MethodPut, root+"/a.ics", "text/calendar", snapshotEventBody("a", "Rewritten"), nil)
				}
				if rr.Code >= 300 {
					return fmt.Errorf("PUT = %d: %s", rr.Code, rr.Body.String())
				}
				return f.db.ACLEntries.SetACL(ctx, root, nil)
			})
			if strings.Contains(body, "Rewritten") {
				t.Fatalf("the read sent a body written after the snapshot its decision came from:\n%s", body)
			}
			if !strings.Contains(body, "Readable") {
				t.Fatalf("the read did not answer the member as its snapshot holds it:\n%s", body)
			}
		})
	}
}
