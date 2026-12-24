package dav

import (
	"fmt"
	"reflect"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// A batched member decision caches, for each path, what a request reading
// that path alone (aclEntriesForResource) reads from PostgreSQL: the same
// rows in the same ACE order, the batch's one query naming every member and
// the collection notwithstanding.
func TestPostgres_MemberACLCacheMatchesSingleReads(t *testing.T) {
	db := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	sharee, err := db.Users.UpsertOAuthUser(ctx, "sharee", "sharee@example.test", "Sharee", "Sharee")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := db.Calendars.Create(ctx, store.Calendar{UserID: owner.ID, Name: "Shared"})
	if err != nil {
		t.Fatal(err)
	}
	collectionPath := calendarCollectionResourcePath(cal.ID)
	shareeHref := fmt.Sprintf("/dav/principals/%d/", sharee.ID)
	ace := func(resourcePath, principal, privilege string, grant bool) store.ACLEntry {
		return store.ACLEntry{ResourcePath: resourcePath, PrincipalHref: principal, IsGrant: grant, Privilege: privilege}
	}
	setACL := func(resourcePath string, entries ...store.ACLEntry) {
		t.Helper()
		if err := db.ACLEntries.SetACL(ctx, resourcePath, entries); err != nil {
			t.Fatalf("set ACL of %s: %v", resourcePath, err)
		}
	}
	setACL(collectionPath, ace(collectionPath, "DAV:authenticated", "read-free-busy", true), ace(collectionPath, shareeHref, "write", false), ace(collectionPath, shareeHref, "read", true))
	for _, member := range []struct{ uid, name string }{
		{"plain", "plain"}, {"spaced", "with space"}, {"percent", "100%"}, {"extension", "d.ics"}, {"legacy-uid", ""},
	} {
		if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: cal.ID, UID: member.uid, ResourceName: member.name, RawICAL: buildCalendarObject(buildVEvent(member.uid)), ETag: "e-" + member.uid}); err != nil {
			t.Fatal(err)
		}
	}
	events, err := db.Events.ListForCalendar(ctx, cal.ID)
	if err != nil {
		t.Fatal(err)
	}
	names := memberNames(events, eventResourceName)
	paths := []string{collectionPath}
	for i, name := range names {
		memberPath, err := memberDecisionPath(calendarPrefix, cal.ID, name)
		if err != nil {
			t.Fatalf("member %q: %v", name, err)
		}
		paths = append(paths, memberPath)
		if i%2 == 0 {
			setACL(memberPath, ace(memberPath, shareeHref, "write", true), ace(memberPath, "DAV:all", "read", false), ace(memberPath, shareeHref, "read", true))
		}
	}

	h := NewDavServer(Options{Store: db})
	requestCtx := withDAVRequestState(ctx)
	if _, _, err := h.memberACLDecider(requestCtx, &store.User{ID: sharee.ID}, owner.ID, collectionPath, names); err != nil {
		t.Fatal(err)
	}
	cache := aclEntryCacheFromContext(requestCtx)
	for _, resourcePath := range paths {
		cached, ok := cache.get(resourcePath)
		if !ok {
			t.Errorf("%s: not cached", resourcePath)
			continue
		}
		read, err := h.aclEntriesForResource(withDAVRequestState(ctx), resourcePath)
		if err != nil {
			t.Fatal(err)
		}
		if !sameEntries(cached, read) {
			t.Errorf("%s: cached %+v\nsingle read %+v", resourcePath, cached, read)
		}
	}
}

// Calendars.ListAccessible answers every calendar it lists as
// Calendars.GetAccessible answers it for the same user, field for field, for
// a calendar the user owns, one an ACL on the calendar shares, one whose ACL
// denies and then grants, one shared to every authenticated principal, and
// one only an entry on one of its members shares. A calendar listing taking
// the stored access from the listing (prepareCalendarListingDecisions) then
// answers storedCalendarAccess without GetAccessible, and reads the shared
// calendars' ACLs in one query; one the listing omits is still resolved by
// GetAccessible.
func TestPostgres_ListAccessibleAccessMatchesGetAccessible(t *testing.T) {
	db := newDAVPostgresStore(t)
	ctx := t.Context()
	owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	sharee, err := db.Users.UpsertOAuthUser(ctx, "sharee", "sharee@example.test", "Sharee", "Sharee")
	if err != nil {
		t.Fatal(err)
	}
	shareeHref := fmt.Sprintf("/dav/principals/%d/", sharee.ID)
	description, color := "Team", "#123456"
	create := func(userID int64, name string, entries ...store.ACLEntry) *store.Calendar {
		t.Helper()
		cal, err := db.Calendars.Create(ctx, store.Calendar{UserID: userID, Name: name, Description: &description, Color: &color, SupportedComponents: []string{"VEVENT", "VTODO"}})
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			resourcePath := calendarCollectionResourcePath(cal.ID)
			for i := range entries {
				entries[i].ResourcePath = resourcePath
			}
			if err := db.ACLEntries.SetACL(ctx, resourcePath, entries); err != nil {
				t.Fatal(err)
			}
		}
		return cal
	}
	grant := func(principal, privilege string) store.ACLEntry {
		return store.ACLEntry{PrincipalHref: principal, IsGrant: true, Privilege: privilege}
	}
	deny := func(principal, privilege string) store.ACLEntry {
		return store.ACLEntry{PrincipalHref: principal, IsGrant: false, Privilege: privilege}
	}
	create(sharee.ID, "Own")
	create(owner.ID, "Collection granted", grant(shareeHref, "read"))
	create(owner.ID, "Write granted", grant(shareeHref, "read"), grant(shareeHref, "write"))
	create(owner.ID, "Denied then granted", deny(shareeHref, "write"), grant(shareeHref, "read"), grant(shareeHref, "write-content"))
	create(owner.ID, "Authenticated", grant("DAV:authenticated", "read-free-busy"))
	objectOnly := create(owner.ID, "Object only")
	if _, err := db.Events.Upsert(ctx, store.Event{CalendarID: objectOnly.ID, UID: "shared", ResourceName: "shared", RawICAL: buildCalendarObject(buildVEvent("shared")), ETag: "e-shared"}); err != nil {
		t.Fatal(err)
	}
	memberPath := objectStatePath(calendarCollectionResourcePath(objectOnly.ID), "shared")
	if err := db.ACLEntries.SetACL(ctx, memberPath, []store.ACLEntry{{ResourcePath: memberPath, PrincipalHref: shareeHref, IsGrant: true, Privilege: "read"}}); err != nil {
		t.Fatal(err)
	}
	denied := create(owner.ID, "Denied", deny(shareeHref, "read"))
	unshared := create(owner.ID, "Unshared")

	listed, err := db.Calendars.ListAccessible(ctx, sharee.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 6 {
		t.Fatalf("ListAccessible listed %d calendars, want 6: %+v", len(listed), listed)
	}
	want := make(map[int64]*store.CalendarAccess, len(listed))
	for i := range listed {
		got, err := db.Calendars.GetAccessible(ctx, listed[i].ID, sharee.ID)
		if err != nil || got == nil {
			t.Fatalf("GetAccessible(%s) = %v, %v", listed[i].Name, got, err)
		}
		if !reflect.DeepEqual(listed[i], *got) {
			t.Errorf("%s: ListAccessible %+v\nGetAccessible %+v", listed[i].Name, listed[i], *got)
		}
		want[listed[i].ID] = got
	}

	acls := &aclPathCountingRepo{ACLRepository: db.ACLEntries}
	calendars := &calendarAccessCountingRepo{CalendarRepository: db.Calendars}
	db.ACLEntries, db.Calendars = acls, calendars
	h := NewDavServer(Options{Store: db})
	requestCtx := withDAVRequestState(ctx)
	user := &store.User{ID: sharee.ID}
	cals, err := h.accessibleCalendars(requestCtx, user)
	if err != nil {
		t.Fatal(err)
	}
	if err := h.prepareCalendarListingDecisions(requestCtx, user, cals); err != nil {
		t.Fatal(err)
	}
	for i := range cals {
		if _, err := h.canReadCalendarCollection(requestCtx, user, &cals[i]); err != nil {
			t.Fatal(err)
		}
		got, err := h.storedCalendarAccess(requestCtx, user, cals[i].ID)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want[cals[i].ID]) {
			t.Errorf("%s: stored access %+v\nGetAccessible %+v", cals[i].Name, got, want[cals[i].ID])
		}
	}
	if acls.queries != 1 {
		t.Errorf("ACL queries = %d, want 1 for every shared calendar", acls.queries)
	}
	if calendars.getAccessible != 0 {
		t.Errorf("GetAccessible calls = %d, want 0 for the calendars listed", calendars.getAccessible)
	}

	for _, cal := range []*store.Calendar{denied, unshared} {
		got, err := h.storedCalendarAccess(requestCtx, user, cal.ID)
		if err != nil || got != nil {
			t.Errorf("%s: stored access = %+v, %v; want none", cal.Name, got, err)
		}
	}
	if calendars.getAccessible != 2 {
		t.Errorf("GetAccessible calls = %d, want one for each calendar the listing omits", calendars.getAccessible)
	}
}
