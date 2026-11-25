package acl

import (
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// DAV:read aggregates read-current-user-privilege-set beside read-free-busy
// (RFC 3744 section 3.12 forbids DAV:read only from containing the write
// privileges), so every principal granted read may see its own
// current-user-privilege-set, as section 3.7 means most users to.
func TestReadContainsReadCurrentUserPrivilegeSet(t *testing.T) {
	principals := ApplicablePrincipals(&store.User{ID: 42})
	entries := []store.ACLEntry{{PrincipalHref: "/dav/principals/42/", IsGrant: true, Privilege: "read"}}
	for _, privilege := range []string{"read", "read-free-busy", "read-current-user-privilege-set"} {
		if granted, decided := DecisionThroughLayers(principals, privilege, entries); !granted || !decided {
			t.Errorf("grant of read decides %s (%t, %t), want granted", privilege, granted, decided)
		}
	}
	for _, privilege := range []string{"read-acl", "write", "write-acl", "unlock"} {
		if granted, _ := DecisionThroughLayers(principals, privilege, entries); granted {
			t.Errorf("grant of read grants %s, which DAV:read does not contain", privilege)
		}
	}
	if !PrivilegeMatches("read", "read-current-user-privilege-set") || PrivilegeMatches("read-current-user-privilege-set", "read") {
		t.Error("DAV:read must contain read-current-user-privilege-set and not the reverse")
	}
}

// A method's own check and current-user-privilege-set decide an aggregate the
// same way: refused when the ACL refuses anything it contains, so a deny of a
// privilege DAV:read contains hides what reading would show, rather than
// current-user-privilege-set saying read is not held while reading succeeds.
func TestAggregateDecisionRefusesWhatAnyContainedPrivilegeRefuses(t *testing.T) {
	principals := ApplicablePrincipals(&store.User{ID: 42})
	ace := func(grant bool, privilege string) store.ACLEntry {
		return store.ACLEntry{PrincipalHref: "/dav/principals/42/", IsGrant: grant, Privilege: privilege}
	}
	tests := []struct {
		name                     string
		member, collection       []store.ACLEntry
		privilege                string
		wantGranted, wantDecided bool
	}{
		{"read with read-free-busy denied first", nil, []store.ACLEntry{ace(false, "read-free-busy"), ace(true, "read")}, "read", false, true},
		// A principal refused read-current-user-privilege-set cannot read the
		// property that would report read, so the refusal leaves reading alone.
		{"read beside a denied read-current-user-privilege-set", nil, []store.ACLEntry{ace(false, "read-current-user-privilege-set"), ace(true, "read")}, "read", true, true},
		{"read-current-user-privilege-set granted alone leaves read undecided", nil, []store.ACLEntry{ace(true, "read-current-user-privilege-set")}, "read", false, false},
		{"read granted ahead of a later read-free-busy deny", nil, []store.ACLEntry{ace(true, "read"), ace(false, "read-free-busy")}, "read", true, true},
		{"the member's read-free-busy deny refuses the collection's read", []store.ACLEntry{ace(false, "read-free-busy")}, []store.ACLEntry{ace(true, "read")}, "read", false, true},
		{"the member's read-free-busy grant leaves read to the collection", []store.ACLEntry{ace(true, "read-free-busy")}, []store.ACLEntry{ace(true, "read")}, "read", true, true},
		{"read-free-busy granted alone decides read unheld", nil, []store.ACLEntry{ace(true, "read-free-busy")}, "read", false, true},
		{"no read entry leaves read undecided", nil, []store.ACLEntry{ace(true, "write")}, "read", false, false},
		{"all with write-acl denied first", nil, []store.ACLEntry{ace(false, "write-acl"), ace(true, "all")}, "all", false, true},
		{"all granted", nil, []store.ACLEntry{ace(true, "all")}, "all", true, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			granted, decided := DecisionThroughLayers(principals, tc.privilege, tc.member, tc.collection)
			if granted != tc.wantGranted || decided != tc.wantDecided {
				t.Fatalf("DecisionThroughLayers(%s) = (%t, %t), want (%t, %t)", tc.privilege, granted, decided, tc.wantGranted, tc.wantDecided)
			}
			if held := HeldThroughLayers(principals, tc.privilege, tc.member, tc.collection); held != granted {
				t.Fatalf("HeldThroughLayers(%s) = %t, but the method check decides %t", tc.privilege, held, granted)
			}
		})
	}
}
