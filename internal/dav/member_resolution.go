package dav

import (
	"context"
	"net/http"
	"slices"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// memberNameCacheKey names one member segment of one collection.
type memberNameCacheKey struct {
	domain       davPathDomain
	collectionID int64
	segment      string
}

// resolveMemberName is the stored name the decoded member segment of
// collection collectionID names. That is the segment without the collection's
// extension (memberNameFromSegment), unless no member has that name and one
// has the segment's legacyMemberName, the segment without its last extension:
// rows stored under that rule stay reached at the URLs their clients wrote.
// A stored name does not record which rule produced it, so any member whose
// name is a URL's legacyMemberName answers at that URL while no member has the
// URL's own name: meeting answers at meeting.2026.
func (h *DavServer) resolveMemberName(ctx context.Context, domain davPathDomain, collectionID int64, segment string) (string, error) {
	names, err := h.resolveMemberNames(ctx, domain, collectionID, []string{segment})
	if err != nil {
		return "", err
	}
	return names[segment], nil
}

// resolveMemberNames is resolveMemberName for each of segments, keyed by
// segment. Every name the segments leave in question is looked up in one read,
// so a multiget of thousands of hrefs costs one round trip here, not one each.
func (h *DavServer) resolveMemberNames(ctx context.Context, domain davPathDomain, collectionID int64, segments []string) (map[string]string, error) {
	names := make(map[string]string, len(segments))
	state := davRequestStateFromContext(ctx)
	var undecided, candidates []string
	for _, segment := range segments {
		if _, seen := names[segment]; seen {
			continue
		}
		name := memberNameFromSegment(segment, domain)
		names[segment] = name
		legacy := legacyMemberName(segment)
		if legacy == name || legacy == "" || collectionID == birthdayCalendarID || h.store == nil {
			continue
		}
		if cached, ok := state.memberName(memberNameCacheKey{domain: domain, collectionID: collectionID, segment: segment}); ok {
			names[segment] = cached
			continue
		}
		undecided = append(undecided, segment)
		candidates = append(candidates, name, legacy)
	}
	stored, err := h.storedMemberNames(ctx, domain, collectionID, candidates)
	if err != nil {
		return nil, err
	}
	for _, segment := range undecided {
		if _, ok := stored[names[segment]]; !ok {
			legacy := legacyMemberName(segment)
			if _, ok := stored[legacy]; ok {
				names[segment] = legacy
			}
		}
		state.putMemberName(memberNameCacheKey{domain: domain, collectionID: collectionID, segment: segment}, names[segment])
	}
	return names, nil
}

// addressableMemberNames are those of names a member can answer at. A legacy
// reading of a segment that has no path of its own is no member the URL can
// name: a/..b never answers for the member a/.
func addressableMemberNames(names ...string) []string {
	return slices.DeleteFunc(names, func(name string) bool { return !addressableMemberName(name) })
}

// memberNameCandidates are the stored names a member answering at segment can
// have, as resolveMemberName tries them.
func memberNameCandidates(segment string, domain davPathDomain) []string {
	name, legacy := memberNameFromSegment(segment, domain), legacyMemberName(segment)
	if legacy == name || legacy == "" {
		return addressableMemberNames(name)
	}
	return addressableMemberNames(name, legacy)
}

// storedMemberNames is the subset of candidates that members of collectionID
// are stored under. Only whether each exists is read, in one metadata read
// without the members' bodies: a URL resolved for a getetag-only REPORT must
// not cost a body read.
func (h *DavServer) storedMemberNames(ctx context.Context, domain davPathDomain, collectionID int64, candidates []string) (map[string]struct{}, error) {
	addressable := addressableMemberNames(slices.Clone(candidates)...)
	if len(addressable) == 0 {
		return nil, nil
	}
	stored := make(map[string]struct{}, len(addressable))
	switch {
	case domain == davPathCalendar && h.store.Events != nil:
		events, err := h.store.Events.ListMetadataByResourceNames(ctx, collectionID, addressable)
		if err != nil {
			return nil, err
		}
		for i := range events {
			stored[eventResourceName(events[i])] = struct{}{}
		}
	case domain == davPathAddressBook && h.store.Contacts != nil:
		contacts, err := h.store.Contacts.ListMetadataByResourceNames(ctx, collectionID, addressable)
		if err != nil {
			return nil, err
		}
		for i := range contacts {
			stored[contactResourceName(contacts[i])] = struct{}{}
		}
	}
	return stored, nil
}

// invalidateRequestResolution drops what the request has read and resolved --
// the cached state invalidateDAVRequestState drops, and the member the
// Request-URI was resolved to -- and resolves the Request-URI again. A request
// retried because the state it was authorized against changed calls it, since
// the member its URL resolved to may be the change.
func (h *DavServer) invalidateRequestResolution(r *http.Request) error {
	invalidateDAVRequestState(r.Context())
	if state := davRequestStateFromContext(r.Context()); state != nil {
		state.clearMemberNames()
		if target, ok := state.primaryDAVTarget(cleanDAVPath(r.URL.Path)); ok && target.Resource {
			target.ResourceName = memberNameFromSegment(target.MemberSegment, target.Domain)
			state.setPrimaryDAVTarget(target)
		}
	}
	return h.resolvePrimaryMemberName(r)
}

// retriedMember resolves cleanPath, a retried write's Request-URI, again
// through parse after the store refused the write with
// store.ErrResourceStateChanged, and returns the member name it now names in
// collectionID. On failure it has answered the request.
//
// The retry re-reads every decision the write was authorized on, but for the
// collection it first resolved: had the URL's collection segment since been
// bound to another collection, by a rename or a new collection taking the
// name, the write would go to the first collection under a member name, ACL
// and locks read from the second. A retry rebinding to the second instead
// would be a different request from the one the client sent, so it is refused
// as the conflicting state change it lost to: 409, as a retry that runs out of
// attempts or finds the segment ambiguous is answered, and not 412, which RFC
// 9110 §13.1 keeps for the client's own conditions.
func (h *DavServer) retriedMember(w http.ResponseWriter, r *http.Request, user *store.User, collectionID int64, cleanPath string,
	parse func(context.Context, *store.User, string) (int64, string, bool, error)) (string, bool) {
	if err := h.invalidateRequestResolution(r); err != nil {
		writeServerFailure(w, err, "failed to resolve resource")
		return "", false
	}
	currentID, name, _, err := parse(r.Context(), user, cleanPath)
	if err != nil {
		writeResolutionError(w, err, "failed to resolve resource")
		return "", false
	}
	if currentID != collectionID {
		http.Error(w, "collection changed while writing; retry the request", http.StatusConflict)
		return "", false
	}
	return name, true
}

// resolvePrimaryMemberName settles the member the Request-URI names, so every
// handler reading the request's target (parsedDAVTarget) reads the member
// resolveMemberName chose.
func (h *DavServer) resolvePrimaryMemberName(r *http.Request) error {
	state := davRequestStateFromContext(r.Context())
	user, ok := auth.UserFromContext(r.Context())
	if state == nil || !ok {
		return nil
	}
	target, ok := state.primaryDAVTarget(cleanDAVPath(r.URL.Path))
	if !ok || !target.Resource {
		return nil
	}
	resolve := h.resolveCalendarID
	if target.Domain == davPathAddressBook {
		resolve = h.resolveAddressBookID
	}
	collectionID, found, err := resolve(r.Context(), user, target.CollectionSegment)
	// A collection the segment names none or several of is left for the
	// handler to answer as it maps that lookup (404 or 409). A lookup that
	// failed is the server's: the member left unresolved would otherwise read
	// as its default name and turn the failure into a client answer.
	if err != nil && !collectionSegmentUnresolved(err) {
		return err
	}
	if err != nil || !found {
		return nil
	}
	name, err := h.resolveMemberName(r.Context(), target.Domain, collectionID, target.MemberSegment)
	if err != nil {
		return err
	}
	if name != target.ResourceName {
		target.ResourceName = name
		state.setPrimaryDAVTarget(target)
	}
	return nil
}
