package dav

import (
	"context"
	"slices"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// prefetchACLEntries loads every entry stored under relevantPaths in one query
// and keys them by the path they are stored under. It reads the entries of
// every principal, as a decision for one resource does: an ACE may name the
// user by any href that denotes it, which only NormalizePrincipalHref matches.
func (h *DavServer) prefetchACLEntries(ctx context.Context, user *store.User, relevantPaths []string) (map[string][]store.ACLEntry, error) {
	if !h.hasACLStore() || user == nil {
		return nil, nil
	}
	entries, err := h.store.ACLEntries.ListByResources(ctx, relevantPaths)
	if err != nil {
		return nil, err
	}
	return groupACLEntriesByPath(entries, len(relevantPaths)), nil
}

// groupACLEntriesByPath keys entries by the path they are stored under, each
// group in ACE order.
func groupACLEntriesByPath(entries []store.ACLEntry, sizeHint int) map[string][]store.ACLEntry {
	byPath := make(map[string][]store.ACLEntry, sizeHint)
	for _, entry := range entries {
		byPath[entry.ResourcePath] = append(byPath[entry.ResourcePath], entry)
	}
	for resourcePath := range byPath {
		acl.SortEntries(byPath[resourcePath])
	}
	return byPath
}

// calendarPrivilegeCount is len(acl.CalendarPrivilegeNames), the privileges a
// batched decider caches the collection's decision of.
const calendarPrivilegeCount = 7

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
	collectionDecisions     [calendarPrivilegeCount]batchedACLDecision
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
	for i, privilege := range acl.CalendarPrivilegeNames {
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
	i := slices.Index(acl.CalendarPrivilegeNames, privilege)
	if i < 0 {
		return batchedACLDecision{}, false
	}
	return d.collectionDecisions[i], true
}

// memberPolicy settles a member the ACL entries leave undecided.
type memberPolicy struct {
	namedDenies bool                        // an entry naming the requester denies (calendars)
	stored      func(privilege string) bool // the stored share's verdict; nil when the domain has none
}

func (p memberPolicy) settle(namesRequester bool, privilege string) memberAccess {
	if p.namedDenies && namesRequester {
		return memberAccessDenied
	}
	if p.stored != nil && p.stored(privilege) {
		return memberAccessGranted
	}
	return memberAccessDenied
}

// calendarMemberPolicy is the fallback of cal's members: an entry naming the
// requester that decides nothing denies, and otherwise the stored share
// decides, as it does for a request naming the member (calendarAccessAt).
func calendarMemberPolicy(cal *store.CalendarAccess) memberPolicy {
	return memberPolicy{namedDenies: true, stored: cal.EffectivePrivileges().Allows}
}

// addressBookMemberPolicy denies what no entry decides: address books have no
// stored-share fallback.
var addressBookMemberPolicy = memberPolicy{}

// member is what the decider makes of privilege on the member resourceName,
// settled by p where the entries decide nothing.
func (d *batchedObjectACLDecider) member(p memberPolicy, resourceName, privilege string) memberAccess {
	access := d.decide(resourceName, privilege)
	if access != memberAccessUndecided {
		return access // Granted, Denied and Unaddressable pass through
	}
	return p.settle(p.namedDenies && d.hasApplicable(resourceName), privilege)
}

// deletedMember is member for the deleted member a tombstone names, which the
// ACL recorded on the tombstone can only deny further: deleting the member
// cleared its own entries, so the stored ones no longer show whom it denied.
func (d *batchedObjectACLDecider) deletedMember(p memberPolicy, tombstone store.DeletedResource, privilege string) memberAccess {
	access := d.member(p, deletedResourceName(tombstone), privilege)
	if access != memberAccessGranted || d.owner || len(tombstone.DenyingACL) == 0 {
		return access
	}
	granted, applicable := acl.DecisionThroughLayers(d.principals, privilege, tombstone.DenyingACL, d.collectionEntries)
	if applicable && !granted {
		return memberAccessDenied
	}
	return access
}

// collectionMember is what the collection's own entries make of privilege on
// any of its members, settled by p where they decide nothing.
func (d *batchedObjectACLDecider) collectionMember(p memberPolicy, privilege string) memberAccess {
	access := d.decideByCollection(privilege)
	if access != memberAccessUndecided {
		return access
	}
	return p.settle(d.collectionNamesRequester(), privilege)
}

// prefetchMemberACLEntries loads the ACL entries of the collection at
// collectionPath and of its members names in one query, so a transfer does not
// issue one ACL query per member. It reads every path from the store, whatever
// the request's ACL cache holds: a collection transfer builds its ACL guard
// from what it answers.
func (h *DavServer) prefetchMemberACLEntries(ctx context.Context, user *store.User, collectionPath string, names []string) (map[string][]store.ACLEntry, error) {
	relevant := make([]string, 0, 1+len(names))
	relevant = append(relevant, collectionPath)
	for _, name := range names {
		relevant = append(relevant, objectStatePath(collectionPath, name))
	}
	return h.prefetchACLEntries(ctx, user, relevant)
}

// cachedMemberACLEntries loads the ACL entries of the collection at
// collectionPath and of as many leading members names as one read of at most
// maxACLEntriesPerRead entries settles, and returns how many: at least one of
// any, and all of them unless the ACLs hold more. It reads only the paths the
// request's ACL cache does not hold, and leaves what it read there for the
// decoration of the same resources, the collection's entries for the rest of
// the request and the members' until the next batch
// (aclEntryCache.putMemberBatch). A path aclCacheKey does not admit is read
// every time and never cached.
func (h *DavServer) cachedMemberACLEntries(ctx context.Context, collectionPath string, names []string) (map[string][]store.ACLEntry, int, error) {
	cache := aclEntryCacheFromContext(ctx)
	byPath := make(map[string][]store.ACLEntry, 1+len(names))
	var missing orderedSet
	need := func(resourcePath string) {
		if cache != nil && aclCacheKey(resourcePath) {
			if entries, cached := cache.get(resourcePath); cached {
				byPath[resourcePath] = entries
				return
			}
		}
		missing.add(resourcePath)
	}
	need(collectionPath)
	paths := make([]string, len(names))
	for i, name := range names {
		paths[i] = objectStatePath(collectionPath, name)
		need(paths[i])
	}
	settled := len(names)
	for unread := missing.items; len(unread) != 0; {
		read, err := h.store.ACLEntries.ListByLeadingResources(ctx, unread, maxACLEntriesPerRead)
		if err != nil {
			return nil, 0, err
		}
		entries := groupACLEntriesByPath(read.Entries, read.Read)
		for _, resourcePath := range unread[:read.Read] {
			byPath[resourcePath] = entries[resourcePath]
		}
		if unread = unread[read.Read:]; len(unread) == 0 {
			break
		}
		// A read the collection's own ACL fills settles no member yet.
		if settled = slices.Index(paths, unread[0]); settled > 0 {
			break
		}
	}
	if cache != nil {
		cache.put(collectionPath, byPath[collectionPath])
		members := make(map[string][]store.ACLEntry, settled)
		for _, resourcePath := range paths[:settled] {
			if aclCacheKey(resourcePath) {
				members[resourcePath] = byPath[resourcePath]
			}
		}
		cache.putMemberBatch(members)
	}
	return byPath, settled, nil
}

// memberNames is the name of each row.
func memberNames[T any](rows []T, name func(T) string) []string {
	names := make([]string, len(rows))
	for i := range rows {
		names[i] = name(rows[i])
	}
	return names
}

// authorizeMembers decides privilege on each row of the collection at
// collectionPath, owned by ownerID, settling what the ACL entries leave
// undecided by policy.
func authorizeMembers[T any](ctx context.Context, h *DavServer, user *store.User, ownerID int64, collectionPath string, rows []T, name func(T) string, policy memberPolicy, privilege string) ([]memberAccess, error) {
	return decideMembers(ctx, h, user, ownerID, collectionPath, rows, name, func(decider *batchedObjectACLDecider, row T) memberAccess {
		return decider.member(policy, name(row), privilege)
	})
}

// authorizeDeletedMembers is authorizeMembers for the deleted members
// tombstones name, each held to the ACL its tombstone recorded too.
func authorizeDeletedMembers(ctx context.Context, h *DavServer, user *store.User, ownerID int64, collectionPath string, tombstones []store.DeletedResource, policy memberPolicy, privilege string) ([]memberAccess, error) {
	return decideMembers(ctx, h, user, ownerID, collectionPath, tombstones, deletedResourceName, func(decider *batchedObjectACLDecider, tombstone store.DeletedResource) memberAccess {
		return decider.deletedMember(policy, tombstone, privilege)
	})
}

// decideMembers has decide judge each row of the collection at collectionPath,
// owned by ownerID, with a decider holding the row's ACL entries. The entries
// of a page of rows are read at once unless they are more than
// maxACLEntriesPerRead, and then in runs of rows, each decided before the next
// is read.
func decideMembers[T any](ctx context.Context, h *DavServer, user *store.User, ownerID int64, collectionPath string, rows []T, name func(T) string, decide func(*batchedObjectACLDecider, T) memberAccess) ([]memberAccess, error) {
	names := memberNames(rows, name)
	access := make([]memberAccess, 0, len(rows))
	for len(access) < len(rows) {
		decided := len(access)
		decider, settled, err := h.memberACLDecider(ctx, user, ownerID, collectionPath, names[decided:])
		if err != nil {
			return nil, err
		}
		for _, row := range rows[decided : decided+settled] {
			access = append(access, decide(decider, row))
		}
	}
	return access, nil
}

// memberACLDecider is the batched decider of the leading members names of the
// collection at collectionPath, owned by ownerID, and how many of them it
// decides (cachedMemberACLEntries). The owner is granted every privilege on
// every addressable member whatever the entries say, and no decision of the
// owner's reads them, so they are read only for anyone else.
func (h *DavServer) memberACLDecider(ctx context.Context, user *store.User, ownerID int64, collectionPath string, names []string) (*batchedObjectACLDecider, int, error) {
	if user == nil || user.ID == ownerID || !h.hasACLStore() {
		return newBatchedObjectACLDecider(user, ownerID, collectionPath, nil), len(names), nil
	}
	entries, settled, err := h.cachedMemberACLEntries(ctx, collectionPath, names)
	if err != nil {
		return nil, 0, err
	}
	return newBatchedObjectACLDecider(user, ownerID, collectionPath, entries), settled, nil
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
