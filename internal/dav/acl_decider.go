package dav

import (
	"context"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// prefetchACLEntries loads every entry stored under relevantPaths in one query
// and keys them by the path they are stored under. It reads the entries of
// every principal, as a decision for one resource does: an ACE may name the
// user by any href that denotes it, which only NormalizePrincipalHref matches.
func (h *DavServer) prefetchACLEntries(ctx context.Context, user *store.User, relevantPaths []string) (map[string][]store.ACLEntry, error) {
	if h == nil || h.store == nil || h.store.ACLEntries == nil || user == nil {
		return nil, nil
	}
	entries, err := h.store.ACLEntries.ListByResources(ctx, relevantPaths)
	if err != nil {
		return nil, err
	}
	result := make(map[string][]store.ACLEntry, len(relevantPaths))
	for _, entry := range entries {
		result[entry.ResourcePath] = append(result[entry.ResourcePath], entry)
	}
	for resourcePath := range result {
		acl.SortEntries(result[resourcePath])
	}
	return result, nil
}

// memberAccess is what a batched decision makes of a privilege on one stored
// member of a collection.
type memberAccess uint8

const (
	// memberAccessUndecided: no applicable entry decides the privilege.
	memberAccessUndecided memberAccess = iota
	memberAccessGranted
	memberAccessDenied
	// memberAccessUnaddressable: the member's stored name has no path of its
	// own (addressableMemberName). It is no ACL refusal: the member is served
	// at no URL, so no response, listing or change report names it, for its
	// owner too, and no ACL can have been set at its path. A sync report
	// passes over such a row or its tombstone as if the change had not
	// happened rather than reading it as access revoked.
	memberAccessUnaddressable
)

type batchedObjectACLDecider struct {
	owner                   bool
	principals              map[string]struct{}
	entriesByPath           map[string][]store.ACLEntry
	collectionPath          string
	collectionEntries       []store.ACLEntry
	collectionDecisions     [7]batchedACLDecision
	collectionHasApplicable bool
	hasObjectEntries        bool
}

type batchedACLDecision struct {
	granted    bool
	applicable bool
}

func newBatchedObjectACLDecider(user *store.User, ownerID int64, collectionPath string, entriesByPath map[string][]store.ACLEntry) *batchedObjectACLDecider {
	decider := &batchedObjectACLDecider{
		owner: user != nil && ownerID == user.ID,
		principals: acl.ApplicablePrincipalsFor(user, acl.ResourcePrincipals{
			OwnerHref: acl.PrincipalHref(ownerID),
		}),
		entriesByPath:  entriesByPath,
		collectionPath: cleanDAVPath(collectionPath),
	}
	decider.collectionEntries = entriesByPath[decider.collectionPath]
	decider.collectionHasApplicable = acl.HasApplicablePrincipal(decider.collectionEntries, decider.principals)
	for i, privilege := range calendarPrivilegeNames {
		granted, applicable := acl.DecisionForPrivilege(decider.collectionEntries, decider.principals, privilege)
		decider.collectionDecisions[i] = batchedACLDecision{granted: granted, applicable: applicable}
	}
	for resourcePath, entries := range entriesByPath {
		if resourcePath != decider.collectionPath && len(entries) != 0 {
			decider.hasObjectEntries = true
			break
		}
	}
	return decider
}

// decide is what the entries decide of privilege on the member resourceName:
// its own entries ahead of the collection's, every privilege for the owner,
// and memberAccessUnaddressable for a member served at no URL whatever the
// entries say.
func (d *batchedObjectACLDecider) decide(resourceName, privilege string) memberAccess {
	// A member with no path of its own would be decided by the entries of the
	// resource its path cleans to, so no entry decides it.
	if !addressableMemberName(resourceName) {
		return memberAccessUnaddressable
	}
	if d == nil {
		return memberAccessUndecided
	}
	if d.owner {
		return memberAccessGranted
	}
	if d.hasObjectEntries {
		if objectEntries := d.objectEntries(resourceName); len(objectEntries) != 0 {
			granted, applicable := acl.DecisionThroughLayers(d.principals, privilege, objectEntries, d.collectionEntries)
			return accessFromDecision(granted, applicable)
		}
	}
	return d.decideByCollection(privilege)
}

// decideByCollection is what the collection's own entries decide of
// privilege on any of its members, every privilege for the owner.
func (d *batchedObjectACLDecider) decideByCollection(privilege string) memberAccess {
	if d == nil {
		return memberAccessUndecided
	}
	if d.owner {
		return memberAccessGranted
	}
	decision, ok := d.collectionDecision(privilege)
	if !ok {
		decision.granted, decision.applicable = acl.DecisionForPrivilege(d.collectionEntries, d.principals, privilege)
	}
	return accessFromDecision(decision.granted, decision.applicable)
}

// collectionNamesRequester reports whether some entry of the collection names
// an applicable principal of the requester.
func (d *batchedObjectACLDecider) collectionNamesRequester() bool {
	return d != nil && d.collectionHasApplicable
}

func (d *batchedObjectACLDecider) hasApplicable(resourceName string) bool {
	if d == nil {
		return false
	}
	if !d.hasObjectEntries {
		return d.collectionHasApplicable
	}
	return acl.HasApplicablePrincipal(d.objectEntries(resourceName), d.principals) || d.collectionHasApplicable
}

func (d *batchedObjectACLDecider) collectionDecision(privilege string) (batchedACLDecision, bool) {
	var index int
	switch privilege {
	case "read":
		index = 0
	case "read-free-busy":
		index = 1
	case "write":
		index = 2
	case "write-content":
		index = 3
	case "write-properties":
		index = 4
	case "bind":
		index = 5
	case "unbind":
		index = 6
	default:
		return batchedACLDecision{}, false
	}
	return d.collectionDecisions[index], true
}

// objectEntries returns the ACL of the member resourceName in ACE order.
func (d *batchedObjectACLDecider) objectEntries(resourceName string) []store.ACLEntry {
	return d.entriesByPath[objectStatePath(d.collectionPath, resourceName)]
}

func accessFromDecision(granted, applicable bool) memberAccess {
	switch {
	case !applicable:
		return memberAccessUndecided
	case granted:
		return memberAccessGranted
	default:
		return memberAccessDenied
	}
}
