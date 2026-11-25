package dav

import (
	"context"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

const ownerProtectedACE = `<D:ace><D:principal><D:href>/dav/principals/1/</D:href></D:principal><D:grant><D:privilege><D:all/></D:privilege></D:grant><D:protected/></D:ace>`

func aceGranting(principal, privilege string) string {
	return `<D:ace><D:principal>` + principal + `</D:principal><D:grant><D:privilege>` + privilege + `</D:privilege></D:grant></D:ace>`
}

func aclBody(aces ...string) string {
	body := `<D:acl xmlns:D="DAV:" xmlns:X="urn:x">`
	for _, ace := range aces {
		body += ace
	}
	return body + `</D:acl>`
}

// sendACL sends body as user 1, the owner of calendar 5, whose ACL starts
// with one grant of read to user 9, and returns the answer with the ACL the
// calendar holds afterwards.
func sendACL(t *testing.T, body string) (int, string, []store.ACLEntry) {
	t.Helper()
	acls := &fakeACLRepo{entries: []store.ACLEntry{delegateACE("/dav/calendars/5", "read", true)}}
	acls.entries[0].PrincipalHref = "/dav/principals/9/"
	h := NewDavServer(Options{Store: &store.Store{
		Users:      &aclReportUserRepo{users: map[int64]store.User{1: {ID: 1}, 2: {ID: 2}, 9: {ID: 9}}},
		Calendars:  &fakeCalendarRepo{calendars: map[int64]*store.Calendar{5: {ID: 5, UserID: 1, Name: "Work"}}},
		Events:     &fakeEventRepo{events: map[string]*store.Event{}},
		Locks:      &fakeLockRepo{},
		ACLEntries: acls,
	}})
	rr := serveDirectAs(h.ServeHTTP, &store.User{ID: 1}, "ACL", "/dav/calendars/5/", "", body)
	entries, err := acls.ListByResource(context.Background(), "/dav/calendars/5")
	if err != nil {
		t.Fatal(err)
	}
	return rr.Code, rr.Body.String(), entries
}

// RFC 3744 section 8.1.1 refuses with DAV:allowed-principal an ACE naming a
// principal the server does not let ACEs name. Every DAV request is
// authenticated, so DAV:unauthenticated could never match; a property
// principal may name only DAV:owner or DAV:group, the properties CalCard
// resolves; and section 12.2 keeps read-acl, alone or within DAV:all, from
// DAV:all, which takes in unauthenticated principals too. A refused ACL
// leaves the stored ACL as it was.
func TestACLRefusesPrincipalsItDoesNotAllow(t *testing.T) {
	tests := []struct {
		name, ace string
	}{
		{"unauthenticated granted read", aceGranting("<D:unauthenticated/>", "<D:read/>")},
		{"a property principal naming an extension property", aceGranting("<D:property><X:delegate/></D:property>", "<D:read/>")},
		{"all granted read-acl", aceGranting("<D:all/>", "<D:read-acl/>")},
		{"all granted all", aceGranting("<D:all/>", "<D:all/>")},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, body, entries := sendACL(t, aclBody(aceGranting("<D:href>/dav/principals/2/</D:href>", "<D:read/>"), tc.ace))
			if code != http.StatusForbidden || !containsCondition(body, "allowed-principal") {
				t.Fatalf("ACL = %d, want 403 DAV:allowed-principal: %s", code, body)
			}
			if len(entries) != 1 || entries[0].PrincipalHref != "/dav/principals/9/" {
				t.Fatalf("refused ACL changed the stored ACL: %#v", entries)
			}
		})
	}
	code, body, entries := sendACL(t, aclBody(aceGranting("<D:all/>", "<D:read/>"), aceGranting("<D:authenticated/>", "<D:read-acl/>")))
	if code != http.StatusOK || len(entries) != 2 {
		t.Fatalf("ACL granting all read and authenticated read-acl = %d (%d entries), want 200: %s", code, len(entries), body)
	}
}

// RFC 3744 section 8.1.1 forbids modifying a protected ACE. A client that
// reads DAV:acl, changes it and writes it back sends the protected owner ACE
// unchanged, which modifies nothing, so it is accepted and ignored; any
// change to it is still refused.
func TestACLIgnoresTheProtectedOwnerACEResubmittedUnchanged(t *testing.T) {
	code, body, entries := sendACL(t, aclBody(ownerProtectedACE, aceGranting("<D:href>/dav/principals/2/</D:href>", "<D:read/>")))
	if code != http.StatusOK {
		t.Fatalf("ACL = %d, want 200: %s", code, body)
	}
	if len(entries) != 1 || entries[0].PrincipalHref != "/dav/principals/2/" || entries[0].Privilege != "read" {
		t.Fatalf("stored ACL = %#v, want only the grant of read to user 2", entries)
	}

	changed := []string{
		`<D:ace><D:principal><D:href>/dav/principals/1/</D:href></D:principal><D:grant><D:privilege><D:read/></D:privilege></D:grant><D:protected/></D:ace>`,
		`<D:ace><D:principal><D:href>/dav/principals/2/</D:href></D:principal><D:grant><D:privilege><D:all/></D:privilege></D:grant><D:protected/></D:ace>`,
	}
	for _, ace := range changed {
		code, body, entries := sendACL(t, aclBody(ace))
		if code != http.StatusForbidden || !containsCondition(body, "no-protected-ace-conflict") || len(entries) != 1 || entries[0].PrincipalHref != "/dav/principals/9/" {
			t.Fatalf("ACL with a changed protected ACE = %d, stored %#v, want 403 DAV:no-protected-ace-conflict: %s", code, entries, body)
		}
	}
}

// RFC 3744 section 10 carries the RFC 4918 section 17 rule that a recipient
// ignores elements it does not know, so an element of another namespace
// anywhere in an ACL body is processed as if it were absent.
func TestACLIgnoresUnknownElements(t *testing.T) {
	grantRead := `<D:principal><D:href>/dav/principals/2/</D:href></D:principal><D:grant><D:privilege><D:read/></D:privilege></D:grant>`
	tests := []struct {
		name, body string
	}{
		{"in acl", aclBody(`<X:note/>`, `<D:ace>`+grantRead+`</D:ace>`)},
		{"in ace", aclBody(`<D:ace><X:note/>` + grantRead + `<X:note/></D:ace>`)},
		{"in principal", aclBody(`<D:ace><D:principal><X:note/><D:href>/dav/principals/2/</D:href></D:principal><D:grant><D:privilege><D:read/></D:privilege></D:grant></D:ace>`)},
		{"in grant", aclBody(`<D:ace><D:principal><D:href>/dav/principals/2/</D:href></D:principal><D:grant><D:privilege><D:read/></D:privilege><X:note/></D:grant></D:ace>`)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			code, body, entries := sendACL(t, tc.body)
			if code != http.StatusOK || len(entries) != 1 || entries[0].PrincipalHref != "/dav/principals/2/" || entries[0].Privilege != "read" {
				t.Fatalf("ACL = %d, stored %#v, want 200 and one grant of read to user 2: %s", code, entries, body)
			}
		})
	}
	code, body, _ := sendACL(t, aclBody(`<D:ace><D:principal><D:href>/dav/principals/2/</D:href></D:principal><D:deny><D:privilege><D:write/></D:privilege><X:note/></D:deny><D:inherited><D:href>/dav/calendars/</D:href><X:note/></D:inherited></D:ace>`))
	if code != http.StatusForbidden || !containsCondition(body, "no-inherited-ace-conflict") {
		t.Fatalf("inherited ACE with extension elements = %d, want 403 DAV:no-inherited-ace-conflict: %s", code, body)
	}
	// An element the DAV: namespace does not define is a malformed ACE, as
	// the report grammars treat one.
	if code, body, _ := sendACL(t, aclBody(`<D:ace><D:bogus/>`+grantRead+`</D:ace>`)); code != http.StatusBadRequest {
		t.Fatalf("ACE with an undefined DAV: element = %d, want 400: %s", code, body)
	}
}

func containsCondition(body, condition string) bool {
	root, err := parseRootElement([]byte(body), davQN("error"))
	if err != nil {
		return false
	}
	for _, child := range root.Children {
		if child.Name == davQN(condition) {
			return true
		}
	}
	return false
}
