package dav

import (
	"context"
	"errors"
	"net/http"
	"sync"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// memberNameCacheKey names one member segment of one collection.
type memberNameCacheKey struct {
	domain       davPathDomain
	collectionID int64
	segment      string
}

type memberNameCache struct {
	mu    sync.Mutex
	names map[memberNameCacheKey]string
}

type memberNameCacheContextKey struct{}

// withMemberNameCache gives a request one cache of the member names its
// segments resolved to, so each costs its lookups once.
func withMemberNameCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, memberNameCacheContextKey{}, &memberNameCache{names: map[memberNameCacheKey]string{}})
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
	name := memberNameFromSegment(segment, domain)
	legacy := legacyMemberName(segment)
	if legacy == name || legacy == "" || collectionID == birthdayCalendarID || h == nil || h.store == nil {
		return name, nil
	}
	key := memberNameCacheKey{domain: domain, collectionID: collectionID, segment: segment}
	cache, _ := ctx.Value(memberNameCacheContextKey{}).(*memberNameCache)
	if cache != nil {
		cache.mu.Lock()
		cached, ok := cache.names[key]
		cache.mu.Unlock()
		if ok {
			return cached, nil
		}
	}
	resolved, err := h.chooseMemberName(ctx, domain, collectionID, name, legacy)
	if err != nil {
		return "", err
	}
	if cache != nil {
		cache.mu.Lock()
		cache.names[key] = resolved
		cache.mu.Unlock()
	}
	return resolved, nil
}

// chooseMemberName is the first of name and legacy that a member of
// collectionID is stored under, or name when neither is. Only whether each
// exists is read, in one metadata read without the members' bodies: a URL
// resolved for a getetag-only REPORT must not cost a body read.
func (h *DavServer) chooseMemberName(ctx context.Context, domain davPathDomain, collectionID int64, name, legacy string) (string, error) {
	// A legacy reading of the segment that has no path of its own is no
	// member the URL can name: a/..b never answers for the member a/.
	candidates := make([]string, 0, 2)
	for _, candidate := range []string{name, legacy} {
		if addressableMemberName(candidate) {
			candidates = append(candidates, candidate)
		}
	}
	if len(candidates) == 0 {
		return name, nil
	}
	stored := make(map[string]struct{}, len(candidates))
	switch {
	case domain == davPathCalendar && h.store.Events != nil:
		events, err := h.store.Events.ListMetadataByResourceNames(ctx, collectionID, candidates)
		if err != nil {
			return "", err
		}
		for i := range events {
			stored[eventResourceName(events[i])] = struct{}{}
		}
	case domain == davPathAddressBook && h.store.Contacts != nil:
		contacts, err := h.store.Contacts.ListMetadataByResourceNames(ctx, collectionID, candidates)
		if err != nil {
			return "", err
		}
		for i := range contacts {
			stored[contactResourceName(contacts[i])] = struct{}{}
		}
	}
	for _, candidate := range candidates {
		if _, ok := stored[candidate]; ok {
			return candidate, nil
		}
	}
	return name, nil
}

// invalidateRequestResolution drops what the request has read and resolved --
// the cached state invalidateDAVRequestState drops, and the member the
// Request-URI was resolved to -- and resolves the Request-URI again. A request
// retried because the state it was authorized against changed calls it, since
// the member its URL resolved to may be the change.
func (h *DavServer) invalidateRequestResolution(r *http.Request) error {
	invalidateDAVRequestState(r.Context())
	if cache, _ := r.Context().Value(memberNameCacheContextKey{}).(*memberNameCache); cache != nil {
		cache.mu.Lock()
		clear(cache.names)
		cache.mu.Unlock()
	}
	if state := davRequestStateFromContext(r.Context()); state != nil {
		if target, ok := state.primaryDAVTarget(cleanDAVPath(r.URL.Path)); ok && target.Resource {
			target.ResourceName = memberNameFromSegment(target.MemberSegment, target.Domain)
			state.setPrimaryDAVTarget(target)
		}
	}
	return h.resolvePrimaryMemberName(r)
}

// writeRetryResolutionFailure answers a retried request whose Request-URI no
// longer resolves: its collection went away or became ambiguous meanwhile.
func writeRetryResolutionFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		http.Error(w, "collection not found", http.StatusNotFound)
	case errors.Is(err, errAmbiguousCalendar), errors.Is(err, errAmbiguousAddressBook):
		http.Error(w, "ambiguous collection path", http.StatusConflict)
	default:
		writeServerFailure(w, err, "failed to resolve resource")
	}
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
		writeRetryResolutionFailure(w, err)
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
