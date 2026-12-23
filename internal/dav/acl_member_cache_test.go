package dav

import (
	"context"
	"reflect"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

const aclPrefetchCollection = "/dav/calendars/12"

func aclPrefetchMemberNames() []string {
	names := make([]string, len(aclPrefetchMembers))
	for i, member := range aclPrefetchMembers {
		names[i] = eventResourceName(store.Event{UID: member.uid, ResourceName: member.resourceName})
	}
	return names
}

// sameEntries compares two answers for one ACL path, an empty answer
// matching a missing one.
func sameEntries(got, want []store.ACLEntry) bool {
	if len(got) == 0 && len(want) == 0 {
		return true
	}
	return reflect.DeepEqual(got, want)
}

// TestMemberACLDeciderCachesWhatSingleReadsAnswer holds the entries a batched
// member decision puts in the request's ACL cache to the ones
// aclEntriesForResource reads for the same resource in a request of its own,
// at the canonical path every member it can serve is decided at, whatever its
// name: escaped in its href, holding the extension, or the UID of a legacy row.
// A member served at no URL leaves nothing in the cache: its name cleans to
// another member's path, whose entries are not its own.
func TestMemberACLDeciderCachesWhatSingleReadsAnswer(t *testing.T) {
	h, _ := aclPrefetchServer()
	sharee := &store.User{ID: aclPrefetchSharee}
	ctx := withDAVRequestState(context.Background())
	if _, _, err := h.memberACLDecider(ctx, sharee, 1, aclPrefetchCollection, aclPrefetchMemberNames()); err != nil {
		t.Fatal(err)
	}
	cache := aclEntryCacheFromContext(ctx)

	paths := []string{aclPrefetchCollection}
	for _, name := range aclPrefetchMemberNames() {
		if decisionPath, err := memberDecisionPath(calendarPrefix, 12, name); err == nil {
			paths = append(paths, decisionPath)
		}
	}
	for _, resourcePath := range paths {
		cached, ok := cache.get(resourcePath)
		if !ok {
			t.Errorf("%s: not cached", resourcePath)
			continue
		}
		read, err := h.aclEntriesForResource(withDAVRequestState(context.Background()), resourcePath)
		if err != nil {
			t.Fatal(err)
		}
		if !sameEntries(cached, read) {
			t.Errorf("%s: cached %+v, a single read answers %+v", resourcePath, cached, read)
		}
	}
	if _, ok := cache.get(aclPrefetchCollection + "/team/../a"); ok {
		t.Error("cached the entries of an unaddressable member's uncleaned path")
	}
}

// TestMemberACLDeciderReadsAgainAfterInvalidation holds the batched member
// decision to the request's ACL cache: paths the request has read are not read
// again, and a write that changes an ACL drops them (invalidateDAVRequestState),
// so the next decision reads and decides on the stored entries.
func TestMemberACLDeciderReadsAgainAfterInvalidation(t *testing.T) {
	h, acls := aclPrefetchServer()
	sharee := &store.User{ID: aclPrefetchSharee}
	ctx := withDAVRequestState(context.Background())
	policy := calendarMemberPolicy(&store.CalendarAccess{Calendar: store.Calendar{ID: 12, UserID: 1}, Privileges: store.CalendarPrivileges{Read: true}, PrivilegesResolved: true})
	decideWrite := func() memberAccess {
		t.Helper()
		decider, _, err := h.memberACLDecider(ctx, sharee, 1, aclPrefetchCollection, []string{"c"})
		if err != nil {
			t.Fatal(err)
		}
		return decider.member(policy, "c", "write")
	}
	if _, err := h.aclEntriesForResource(ctx, aclPrefetchCollection); err != nil {
		t.Fatal(err)
	}

	if got := decideWrite(); got != memberAccessGranted {
		t.Fatalf("write on c = %v, want granted", got)
	}
	if got := decideWrite(); got != memberAccessGranted {
		t.Fatalf("write on c decided again = %v, want granted", got)
	}
	if acls.reads[aclPrefetchCollection] != 1 || acls.reads[aclPrefetchCollection+"/c"] != 1 {
		t.Fatalf("reads = %v, want the collection's and c's ACL read once each", acls.reads)
	}

	if err := acls.SetACL(ctx, aclPrefetchCollection+"/c", []store.ACLEntry{delegateACE(aclPrefetchCollection+"/c", "write", false)}); err != nil {
		t.Fatal(err)
	}
	invalidateDAVRequestState(ctx)

	if got := decideWrite(); got != memberAccessDenied {
		t.Errorf("write on c after the ACL changed = %v, want denied", got)
	}
	if acls.reads[aclPrefetchCollection+"/c"] != 2 {
		t.Errorf("reads after invalidation = %v, want c's ACL read again", acls.reads)
	}
	entries, err := h.aclEntriesForResource(ctx, aclPrefetchCollection+"/c")
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].IsGrant {
		t.Errorf("c's ACL after the write = %+v, want the stored deny", entries)
	}
}

// TestMemberACLDeciderKeepsOneBatchOfMembers bounds what batched member
// decisions leave in the request's ACL cache to the members of the last
// batch: a REPORT paging through a large collection does not hold every
// member's entries until it ends. The collection's own entries stay.
func TestMemberACLDeciderKeepsOneBatchOfMembers(t *testing.T) {
	h, _ := aclPrefetchServer()
	sharee := &store.User{ID: aclPrefetchSharee}
	ctx := withDAVRequestState(context.Background())
	for _, page := range [][]string{{"a", "b"}, {"c"}} {
		if _, _, err := h.memberACLDecider(ctx, sharee, 1, aclPrefetchCollection, page); err != nil {
			t.Fatal(err)
		}
	}
	cache := aclEntryCacheFromContext(ctx)
	for resourcePath, want := range map[string]bool{
		aclPrefetchCollection:        true,
		aclPrefetchCollection + "/a": false,
		aclPrefetchCollection + "/b": false,
		aclPrefetchCollection + "/c": true,
	} {
		if _, got := cache.get(resourcePath); got != want {
			t.Errorf("%s cached = %v, want %v", resourcePath, got, want)
		}
	}
}

// TestPrefetchMemberACLEntriesReadsPastTheCache holds the read a collection
// transfer builds its ACL guard from (prefetchMemberACLEntries) to the store:
// it reads every path it is given, whatever the request's ACL cache holds.
func TestPrefetchMemberACLEntriesReadsPastTheCache(t *testing.T) {
	h, acls := aclPrefetchServer()
	sharee := &store.User{ID: aclPrefetchSharee}
	ctx := withDAVRequestState(context.Background())
	stale := []store.ACLEntry{delegateACE(aclPrefetchCollection, "all", false)}
	cache := aclEntryCacheFromContext(ctx)
	cache.put(aclPrefetchCollection, stale)
	cache.put(aclPrefetchCollection+"/c", stale)

	entries, err := h.prefetchMemberACLEntries(ctx, sharee, aclPrefetchCollection, []string{"c"})
	if err != nil {
		t.Fatal(err)
	}

	if acls.reads[aclPrefetchCollection] != 1 || acls.reads[aclPrefetchCollection+"/c"] != 1 {
		t.Errorf("reads = %v, want the collection's and c's ACL read", acls.reads)
	}
	if got := entries[aclPrefetchCollection]; len(got) != 3 || got[0].Privilege != "read" {
		t.Errorf("collection ACL = %+v, want the three stored entries", got)
	}
	if got := entries[aclPrefetchCollection+"/c"]; len(got) != 1 || got[0].Privilege != "write" || !got[0].IsGrant {
		t.Errorf("c's ACL = %+v, want the stored write grant", got)
	}
}
