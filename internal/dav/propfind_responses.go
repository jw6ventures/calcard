package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// depthIncludesChildren reports whether a PROPFIND depth asks for a
// collection's members. Depth: infinity includes them at every level; the
// builders that own multi-level hierarchies additionally recurse when the
// depth is "infinity".
func depthIncludesChildren(depth string) bool {
	return depth == "1" || depth == "infinity"
}

// propfindBudget is what a build charges its finished responses to. PROPFIND
// charges the multistatus byte budget alone (multistatusByteBudget); an
// expand-property report also reserves each response against its response
// count and nets out the nested expansions finishing charged
// (expandPropertyBudget).
type propfindBudget interface {
	// mark is taken before a batch is finished; keep then charges the
	// finished batch less what was charged since the mark.
	mark() int
	// keep charges a finished batch, or refuses it with
	// errMultistatusTooLarge once the answer cannot fit.
	keep(batch []response, mark int) error
	// bytes is the byte budget the dead-property reads are capped by.
	bytes() *multistatusByteBudget
}

func (b *multistatusByteBudget) mark() int { return 0 }

func (b *multistatusByteBudget) keep(batch []response, _ int) error {
	for i := range batch {
		if err := b.spend(batch[i]); err != nil {
			return err
		}
	}
	return nil
}

func (b *multistatusByteBudget) bytes() *multistatusByteBudget { return b }

// propfindBuild is one run of the PROPFIND builders. Responses are built in
// the order the answer carries them and finished -- decorated, stripped for
// DAV:allprop, filtered to the selection, expanded for expand-property --
// a batch at a time as they are built (flush), each batch charged to the
// build's budget before the next is read. A collection's members are read as
// metadata pages, and their stored bodies only when the selection sends them,
// in batches capped at reportBodyBatchBytes, so the build holds one page of
// unfinished responses or one batch of bodies besides the finished answer,
// which the budget bounds.
type propfindBuild struct {
	h    *DavServer
	r    *http.Request
	user *store.User
	// req is the selection; nil builds every property, unfinished but
	// decorated.
	req  *propfindRequest
	mask propDecorationMask
	// budget is nil for a build whose result is not itself the answer.
	budget propfindBudget
	// strip removes what DAV:allprop keeps out of the hierarchy built.
	strip func([]response)
	// finished is how many leading responses are in final form.
	finished int
	// visit, when set, makes the build a candidate walk
	// (walkPropfindCandidates): each batch is handed to visit as built and
	// then kept as its href alone.
	visit func(ctx context.Context, batch []response) error
	// candidateRows counts the member rows a candidate walk has read, as
	// each page arrives and before any is authorized: a row the user may not
	// read costs the walk as much as one it may, so the candidate row limit
	// counts both, apart from the response limit the kept responses count
	// against.
	candidateRows int
}

func (h *DavServer) newPropfindBuild(r *http.Request, user *store.User, req *propfindRequest, budget propfindBudget) *propfindBuild {
	b := &propfindBuild{h: h, r: r, user: user, req: req, mask: decorationMaskFor(req), budget: budget}
	if budget != nil {
		b.mask.deadBudget = budget.bytes()
	}
	return b
}

// buildPropfindResponses builds the answer to a PROPFIND of reqPath. A
// request with a selection is charged to the multistatus byte budget as it is
// built and refused with errMultistatusTooLarge once it cannot fit.
func (h *DavServer) buildPropfindResponses(ctx context.Context, r *http.Request, reqPath, depth string, user *store.User, propfindReq *propfindRequest) ([]response, error) {
	var budget propfindBudget
	if propfindReq != nil {
		budget = h.newMultistatusByteBudget()
	}
	return h.newPropfindBuild(r, user, propfindReq, budget).build(ctx, reqPath, depth)
}

// walkPropfindCandidates walks the hierarchy at reqPath down to depth as a
// PROPFIND builds it, for a report that selects among the resources there
// rather than answering with them all. Members are read as metadata alone,
// never their bodies, and nothing is decorated: each batch of responses is
// handed to visit as it is built, carrying only the properties the builders
// set, and is then kept as its href alone, so the walk holds one batch of
// candidates however many it visits. A walk that reaches the response limit,
// or the candidate row limit, cannot visit every candidate, and is refused
// with errTooManyCandidateRows rather than answered from the ones it reached.
func (h *DavServer) walkPropfindCandidates(ctx context.Context, reqPath, depth string, user *store.User, visit func(ctx context.Context, batch []response) error) error {
	b := &propfindBuild{h: h, user: user, visit: visit}
	_, err := b.build(ctx, reqPath, depth)
	return err
}

func (b *propfindBuild) build(ctx context.Context, reqPath, depth string) ([]response, error) {
	h, user := b.h, b.user
	cleanPath := path.Clean(reqPath)
	if !strings.HasPrefix(cleanPath, "/dav") {
		return nil, http.ErrNotSupported
	}

	var responses []response
	var err error
	switch {
	case cleanPath == "/dav" || cleanPath == "/dav/":
		b.strip = func(responses []response) {
			stripCalendarAllprop(responses)
			stripAddressBookAllprop(responses)
			stripPrincipalAllprop(responses)
		}
		responses, err = b.rootResponses(ctx, cleanPath, depth)
	case strings.HasPrefix(cleanPath, "/dav/principals"):
		b.strip = stripPrincipalAllprop
		responses, err = h.principalResponses(cleanPath, depth, user)
	case strings.HasPrefix(cleanPath, "/dav/calendars"):
		b.strip = stripCalendarAllprop
		responses, err = b.calendarResponses(ctx, cleanPath, depth, nil)
		responses, err = b.lockNullFallback(ctx, cleanPath, responses, err)
		if err == nil {
			responses, err = h.appendLockNullMembers(ctx, user, cleanPath, depth, responses)
		}
	case strings.HasPrefix(cleanPath, "/dav/addressbooks"):
		b.strip = stripAddressBookAllprop
		responses, err = b.addressBookResponses(ctx, cleanPath, depth, nil)
		responses, err = b.lockNullFallback(ctx, cleanPath, responses, err)
		if err == nil {
			responses, err = h.appendLockNullMembers(ctx, user, cleanPath, depth, responses)
		}
	default:
		collection, ok := h.davRegistry().registeredExtensionCollection(cleanPath)
		if !ok {
			return nil, http.ErrNotSupported
		}
		href := normalizeDAVHref(collection.Href)
		if !strings.HasSuffix(href, "/") {
			href += "/"
		}
		if collection.Name == "" {
			collection.Name = path.Base(strings.TrimSuffix(href, "/"))
		}
		responses = []response{collectionResponse(href, collection.Name)}
	}
	if err != nil {
		return nil, err
	}
	responses, err = h.appendCollectionContributors(ctx, b.r, user, cleanPath, depth, responses)
	if err != nil {
		return nil, err
	}
	if err := b.flush(ctx, responses); err != nil {
		return nil, err
	}
	return responses, nil
}

// rootResponses builds the DAV root and, by depth, what lies below it.
func (b *propfindBuild) rootResponses(ctx context.Context, cleanPath, depth string) ([]response, error) {
	h, user := b.h, b.user
	principalHref := h.principalURL(user)
	res := []response{rootCollectionResponse(ensureCollectionHref(cleanPath), principalHref)}
	switch depth {
	case "1":
		res = h.appendMultistatusResponses(res, []response{
			collectionResponse(ensureCollectionHref("/dav/calendars"), "Calendars"),
			collectionResponse(ensureCollectionHref("/dav/addressbooks"), "Address Books"),
			principalResponse(ensureCollectionHref(principalHref), user),
		})
	case "infinity":
		// Recurse into each home set; their builders emit the collection
		// response followed by every member.
		var err error
		res, err = b.calendarResponses(ctx, "/dav/calendars", depth, res)
		if err != nil {
			return nil, err
		}
		res, err = h.appendLockNullMembers(ctx, user, "/dav/calendars", depth, res)
		if err != nil {
			return nil, err
		}
		if !h.multistatusBuildComplete(res) {
			res, err = b.addressBookResponses(ctx, "/dav/addressbooks", depth, res)
			if err != nil {
				return nil, err
			}
			res, err = h.appendLockNullMembers(ctx, user, "/dav/addressbooks", depth, res)
			if err != nil {
				return nil, err
			}
		}
		if !h.multistatusBuildComplete(res) {
			res = h.appendMultistatusResponses(res, []response{principalResponse(ensureCollectionHref(principalHref), user)})
		}
	}
	return res, nil
}

// lockNullFallback answers cleanPath as a lock-null resource when the
// builder found nothing there: it failed, or answered a single 404. A build
// that already finished responses found the resource, so its failure stands.
func (b *propfindBuild) lockNullFallback(ctx context.Context, cleanPath string, responses []response, err error) ([]response, error) {
	if b.finished > 0 {
		return responses, err
	}
	if err != nil {
		lockNull, lockErr := b.h.lockNullResourceResponse(ctx, b.user, cleanPath, "")
		if lockErr != nil {
			return nil, lockErr
		}
		if lockNull == nil {
			return nil, err
		}
		return []response{*lockNull}, nil
	}
	if len(responses) == 1 && responses[0].Status == httpStatusNotFound {
		lockNull, lockErr := b.h.lockNullResourceResponse(ctx, b.user, cleanPath, responses[0].Href)
		if lockErr != nil {
			return nil, lockErr
		}
		if lockNull != nil {
			return []response{*lockNull}, nil
		}
	}
	return responses, nil
}

// flush finishes the responses built since the last flush and charges them
// to the build's budget. Once the answer is past the response limit it will
// be refused whatever it holds, so nothing more is finished: a budgeted
// build refuses it there with errMultistatusTooLarge.
func (b *propfindBuild) flush(ctx context.Context, responses []response) error {
	if b.finished >= len(responses) {
		return nil
	}
	batch := responses[b.finished:]
	b.finished = len(responses)
	if b.visit != nil {
		return b.visitBatch(ctx, responses, batch)
	}
	if _, exceeded := b.h.capMultistatusResponses(responses); exceeded {
		if b.budget != nil {
			return errMultistatusTooLarge
		}
		return nil
	}
	mark := 0
	if b.budget != nil {
		mark = b.budget.mark()
	}
	if err := b.h.decoratePropfindResponses(ctx, b.r, b.user, batch, b.mask); err != nil {
		return err
	}
	req := b.req
	switch {
	case req == nil:
	case req.AllProp != nil:
		if b.strip != nil {
			b.strip(batch)
		}
	case req.PropName != nil:
		// RFC 4918 §9.1: <propname/> asks for the names of the resource's
		// properties, not their values.
		for i := range batch {
			batch[i] = propnamePropfindResponse(batch[i])
		}
	case req.Prop != nil:
		for i := range batch {
			filtered, err := filterPropfindResponse(ctx, batch[i], req)
			if err != nil {
				return err
			}
			batch[i] = filtered
			if req.expandErr != nil {
				return req.expandErr
			}
		}
	}
	if b.budget != nil {
		return b.budget.keep(batch, mark)
	}
	return nil
}

// visitBatch hands a candidate walk's batch to its visitor, then keeps each
// response as its href and status alone: the builders read no more of a
// response they have built than that. A walk whose responses pass the
// response limit or the candidate row limit is refused; the member rows it
// read, readable or not, were checked against the latter as they were read
// (appendPropfindMembers).
func (b *propfindBuild) visitBatch(ctx context.Context, responses, batch []response) error {
	if _, exceeded := b.h.capMultistatusResponses(responses); exceeded || len(responses) > b.h.reportCandidateRowLimit() {
		return errTooManyCandidateRows
	}
	if err := b.visit(ctx, batch); err != nil {
		return err
	}
	for i := range batch {
		batch[i] = response{Href: batch[i].Href, Status: batch[i].Status}
	}
	return nil
}

// dataSent reports whether the build sends the stored data of members, which
// are then read with their bodies: a selection naming calendar-data or
// address-data where they are properties (expand-property; PROPFIND
// suppresses them), or none at all, which builds every property. DAV:allprop
// strips the data, DAV:propname sends no values, and a candidate walk sends
// nothing.
func (b *propfindBuild) dataSent(named func(*propfindPropQuery) bool) bool {
	if b.req == nil {
		return b.visit == nil
	}
	return !b.req.suppressData && b.req.Prop != nil && named(b.req.Prop)
}

// lockNullResourceResponse answers a PROPFIND of cleanPath when it is a
// lock-null resource. A non-empty href is the one the answer for an absent
// member at cleanPath carried, so the resource is named as a mapped member at
// that spelling would be; with none, the lock's root names it.
func (h *DavServer) lockNullResourceResponse(ctx context.Context, user *store.User, cleanPath, href string) (*response, error) {
	if h == nil || h.store == nil || h.store.Locks == nil || user == nil {
		return nil, nil
	}
	canonicalPath, err := h.canonicalDAVPath(ctx, user, cleanPath)
	if err != nil {
		return nil, collectionLookupFailure(err)
	}
	locks, err := h.store.Locks.ListByResource(ctx, canonicalPath)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	for i := range locks {
		lock := &locks[i]
		if lock.ExpiresAt.Before(now) {
			continue
		}
		// A lock on a mapped URL is its resource's state, which the
		// resource's own answer reports or withholds.
		if exists, err := h.lockTargetExists(ctx, user, cleanPath); err != nil || exists {
			return nil, err
		}
		publicPath := publicDAVLockRoot(lock.ResourcePath)
		allowed, err := h.checkACLPrivilege(ctx, user, path.Dir(publicPath), "read")
		if err != nil {
			return nil, err
		}
		if !allowed {
			return nil, nil
		}
		if href == "" {
			href = escapeDAVPath(publicPath)
		}
		result := resourceResponse(href, statusOKProp(path.Base(publicPath), resourceType{}))
		return &result, nil
	}
	return nil, nil
}

func (h *DavServer) appendLockNullMembers(ctx context.Context, user *store.User, cleanPath, depth string, responses []response) ([]response, error) {
	if !depthIncludesChildren(depth) || h == nil || h.store == nil || h.store.Locks == nil || user == nil {
		return responses, nil
	}
	parentPath := cleanDAVPath(cleanPath)
	locks, err := h.store.Locks.ListByResourcePrefix(ctx, strings.TrimSuffix(parentPath, "/")+"/")
	if err != nil {
		return nil, err
	}
	seen := make(map[string]struct{}, len(responses))
	for i := range responses {
		seen[normalizeDAVHref(responses[i].Href)] = struct{}{}
	}
	now := time.Now()
	for i := range locks {
		lock := &locks[i]
		if lock.ExpiresAt.Before(now) {
			continue
		}
		if _, pending := publicPendingCollectionPath(lock.ResourcePath); pending && lock.UserID != user.ID {
			continue
		}
		publicPath := publicDAVLockRoot(lock.ResourcePath)
		candidatePath := cleanDAVPath(publicPath)
		if depth == "1" {
			if path.Dir(candidatePath) != parentPath {
				continue
			}
		} else if !strings.HasPrefix(candidatePath, strings.TrimSuffix(parentPath, "/")+"/") {
			continue
		}
		if _, ok := seen[candidatePath]; ok {
			continue
		}
		exists, err := h.lockTargetExists(ctx, user, publicPath)
		if err != nil {
			return nil, err
		}
		if exists {
			continue
		}
		allowed, err := h.checkACLPrivilege(ctx, user, path.Dir(publicPath), "read")
		if err != nil {
			return nil, err
		}
		if !allowed {
			continue
		}
		responses = h.appendMultistatusResponses(responses, []response{
			resourceResponse(escapeDAVPath(publicPath), statusOKProp(path.Base(publicPath), resourceType{})),
		})
		seen[candidatePath] = struct{}{}
	}
	return responses, nil
}

// stripCalendarAllprop removes the CalDAV properties RFC 4791 keeps out of a
// DAV:allprop response. §5.2.1, §5.2.2, §5.2.3, §5.2.4, §5.2.5 through §5.2.9,
// §6.2.1 and §7.5.1 each carry a SHOULD NOT for their property, and the rule is
// absence rather than a 404: allprop returns the properties the server chooses
// to expose that way, so an excluded one simply is not there.
func stripCalendarAllprop(responses []response) {
	for i := range responses {
		for j := range responses[i].Propstat {
			prop := &responses[i].Propstat[j].Prop
			prop.CalendarData = ""
			// §7.5.1 applies wherever the property is defined, and it is defined
			// on calendar object resources as well as on their collections.
			prop.CalDAVSupportedCollationSet = nil
			if prop.ResourceType == nil || prop.ResourceType.Calendar == nil {
				continue
			}
			prop.CalendarDescription = nil
			prop.CalendarTimezone = nil
			prop.SupportedCalendarComponentSet = nil
			prop.SupportedCalendarData = nil
			prop.CalendarHomeSet = nil
			prop.MaxResourceSize = ""
			prop.MinDateTime = ""
			prop.MaxDateTime = ""
			prop.MaxInstances = ""
			prop.MaxAttendeesPerInstance = ""
		}
	}
}

func (h *DavServer) appendCollectionContributors(ctx context.Context, r *http.Request, user *store.User, cleanPath, depth string, responses []response) ([]response, error) {
	if !depthIncludesChildren(depth) || h.multistatusBuildComplete(responses) {
		return responses, nil
	}
	collections, err := h.davRegistry().contributeCollections(RequestContext{
		Context: ctx,
		User:    user,
		Request: r,
		Path:    cleanPath,
		Depth:   depth,
	})
	if err != nil {
		return nil, err
	}
	for _, c := range collections {
		href := normalizeDAVHref(c.Href)
		if strings.HasSuffix(c.Href, "/") && !strings.HasSuffix(href, "/") {
			href += "/"
		}
		if href == "." || href == "" {
			continue
		}
		if c.Name == "" {
			c.Name = path.Base(strings.TrimSuffix(href, "/"))
		}
		responses = h.appendMultistatusResponses(responses, []response{collectionResponse(href, c.Name)})
		if h.multistatusBuildComplete(responses) {
			break
		}
	}
	return responses, nil
}

// calendarResponses appends to res the calendar hierarchy at cleanPath down to
// depth.
func (b *propfindBuild) calendarResponses(ctx context.Context, cleanPath, depth string, res []response) ([]response, error) {
	h, user := b.h, b.user
	relPath := strings.Trim(strings.TrimPrefix(cleanPath, "/dav/calendars"), "/")
	if relPath == "" {
		base := ensureCollectionHref("/dav/calendars")
		res = h.appendMultistatusResponses(res, []response{collectionResponse(base, "Calendars")})
		if depthIncludesChildren(depth) {
			cals, err := h.accessibleCalendars(ctx, user)
			if err != nil {
				return nil, err
			}
			principalHref := h.principalURL(user)

			birthdayHref := birthdayCalendarHref()
			birthdayState, err := h.birthdayCollectionState(ctx, user.ID)
			if err != nil {
				return nil, err
			}
			res = h.appendMultistatusResponses(res, []response{birthdayCalendarCollection(birthdayHref, principalHref, birthdayState)})
			if depth == "infinity" && !h.multistatusBuildComplete(res) && h.store != nil && h.store.Contacts != nil {
				res, err = b.appendBirthdayMembers(ctx, birthdayHref, res)
				if err != nil {
					return nil, err
				}
			}
			for i := range cals {
				if h.multistatusBuildComplete(res) {
					break
				}
				c := &cals[i]
				readable, err := h.canReadCalendarCollection(ctx, user, c)
				if err != nil {
					return nil, err
				}
				if !readable {
					continue
				}
				href := ensureCollectionHref(path.Join("/dav/calendars", fmt.Sprint(c.ID)))
				ctag := strconv.FormatInt(c.CTag, 10)
				syncToken := buildSyncToken("cal", c.ID, c.UpdatedAt)
				res = h.appendMultistatusResponses(res, []response{calendarCollectionResponseWithPrivileges(href, c.Name, c.Calendar, principalHref, syncToken, ctag, c.EffectivePrivileges())})
				if depth == "infinity" && !h.multistatusBuildComplete(res) {
					res, err = b.appendCalendarMembers(ctx, c, href, res)
					if err != nil {
						return nil, err
					}
				}
			}
		}
		return res, nil
	}

	segments, ok := propfindPathSegments(ctx, cleanPath, relPath)
	if !ok {
		return nil, http.ErrNotSupported
	}
	calID, err := strconv.ParseInt(segments[0], 10, 64)
	if calID == birthdayCalendarID {
		href := birthdayCalendarHref()
		principalHref := h.principalURL(user)
		state, err := h.birthdayCollectionState(ctx, user.ID)
		if err != nil {
			return nil, err
		}
		res = h.appendMultistatusResponses(res, []response{birthdayCalendarCollection(href, principalHref, state)})
		if depthIncludesChildren(depth) {
			return b.appendBirthdayMembers(ctx, ensureCollectionHref(href), res)
		}
		return res, nil
	}

	var cal *store.CalendarAccess
	if err != nil {
		cal, err = h.loadCalendarByName(ctx, user, segments[0])
		if err != nil {
			if errors.Is(err, errAmbiguousCalendar) {
				return nil, errAmbiguousCalendar
			}
			return nil, http.ErrNotSupported
		}
	} else {
		cal, err = h.loadDiscoverableCalendar(ctx, user, calID)
		if err != nil {
			return nil, err
		}
	}

	if len(segments) == 2 {
		resourceName, err := h.resolveMemberName(ctx, davPathCalendar, cal.ID, segments[1])
		if err != nil {
			return nil, err
		}
		if resourceName == "" {
			return nil, http.ErrNotSupported
		}
		resourceHref := requestObjectHref(ctx, cleanPath)
		allowed, err := h.canAccessCalendarObject(ctx, user, cal, resourceName, "read")
		if err != nil {
			return nil, err
		}
		if !allowed {
			return append(res, response{Href: resourceHref, Status: httpStatusNotFound}), nil
		}
		event, err := h.store.Events.GetByResourceName(ctx, cal.ID, resourceName)
		if err != nil {
			return nil, err
		}
		if event == nil {
			return append(res, response{Href: resourceHref, Status: httpStatusNotFound}), nil
		}
		return append(res, resourceResponse(resourceHref, etagProp(event.ETag, event.RawICAL, true))), nil
	}
	readable, err := h.canReadCalendarCollection(ctx, user, cal)
	if err != nil {
		return nil, err
	}
	if !readable {
		return nil, store.ErrNotFound
	}

	href := requestCollectionHref(cleanPath)
	ctag := strconv.FormatInt(cal.CTag, 10)
	syncToken := buildSyncToken("cal", cal.ID, cal.UpdatedAt)
	principalHref := h.principalURL(user)
	res = h.appendMultistatusResponses(res, []response{calendarCollectionResponseWithPrivileges(href, cal.Name, cal.Calendar, principalHref, syncToken, ctag, cal.EffectivePrivileges())})
	if depthIncludesChildren(depth) {
		return b.appendCalendarMembers(ctx, cal, ensureCollectionHref(href), res)
	}
	return res, nil
}

// appendBirthdayMembers appends the generated birthday events, one contact at
// a time (birthdaySource), finishing them a page at a time.
func (b *propfindBuild) appendBirthdayMembers(ctx context.Context, baseHref string, res []response) ([]response, error) {
	h := b.h
	contacts, err := h.listBoundedBirthdayContacts(ctx, b.user.ID)
	if err != nil {
		return nil, err
	}
	base := strings.TrimSuffix(baseHref, "/") + "/"
	source := birthdaySource{contacts: contacts, year: birthdayGenerationYear()}
	err = source.each(ctx, func(event store.Event) error {
		if h.multistatusBuildComplete(res) {
			return errBirthdayMembersComplete
		}
		res = append(res, rawCalendarResourceReportResponse(calendarObjectHref(base, eventResourceName(event)), event, calendarDataProjection{}))
		if len(res)-b.finished >= multistatusPageSize {
			return b.flush(ctx, res)
		}
		return nil
	})
	if err != nil && !errors.Is(err, errBirthdayMembersComplete) {
		return nil, err
	}
	return res, b.flush(ctx, res)
}

// errBirthdayMembersComplete stops generating birthday members once the
// build holds as many responses as the answer may.
var errBirthdayMembersComplete = errors.New("birthday members complete")

// propfindPathSegments splits the path below a collection home into its
// collection segment and, for a member, the decoded member segment, which
// keeps a slash the Request-URI wrote %2F. The bool is false for a path deeper
// than a member.
func propfindPathSegments(ctx context.Context, cleanPath, relPath string) ([]string, bool) {
	if target := parsedDAVTarget(ctx, cleanPath); target.Resource {
		return []string{target.CollectionSegment, target.MemberSegment}, true
	}
	segments := strings.Split(relPath, "/")
	return segments, len(segments) <= 2
}

func (h *DavServer) canReadCalendarCollection(ctx context.Context, user *store.User, cal *store.CalendarAccess) (bool, error) {
	if cal == nil {
		return false, nil
	}
	allowed, denied, err := h.calendarPrivilegeDecision(ctx, user, &cal.Calendar, calendarCollectionResourcePath(cal.ID), "read")
	if err != nil || allowed || denied {
		return allowed, err
	}
	return cal.EffectivePrivileges().Allows("read"), nil
}

func (h *DavServer) loadDiscoverableCalendar(ctx context.Context, user *store.User, calendarID int64) (*store.CalendarAccess, error) {
	cal, err := h.loadCalendar(ctx, user, calendarID)
	if err == nil {
		return cal, nil
	}
	if !errors.Is(err, store.ErrNotFound) && !errors.Is(err, errForbidden) {
		return nil, err
	}

	calendars, err := h.accessibleCalendars(ctx, user)
	if err != nil {
		return nil, err
	}
	for _, candidate := range calendars {
		if candidate.ID == calendarID {
			copy := candidate
			return &copy, nil
		}
	}
	return nil, store.ErrNotFound
}

// addressBookResponses appends to res the address book hierarchy at cleanPath
// down to depth.
func (b *propfindBuild) addressBookResponses(ctx context.Context, cleanPath, depth string, res []response) ([]response, error) {
	h, user := b.h, b.user
	relPath := strings.Trim(strings.TrimPrefix(cleanPath, "/dav/addressbooks"), "/")
	if relPath == "" {
		base := ensureCollectionHref("/dav/addressbooks")
		res = h.appendMultistatusResponses(res, []response{collectionResponse(base, "Address Books")})
		if depthIncludesChildren(depth) {
			books, err := h.accessibleAddressBooks(ctx, user)
			if err != nil {
				return nil, err
			}
			principalHref := h.principalURL(user)
			for i := range books {
				if h.multistatusBuildComplete(res) {
					break
				}
				book := &books[i]
				readable, err := h.canReadAddressBookCollection(ctx, user, book)
				if err != nil {
					return nil, err
				}
				if !readable {
					continue
				}
				href := ensureCollectionHref(path.Join("/dav/addressbooks", fmt.Sprint(book.ID)))
				ctag := strconv.FormatInt(book.CTag, 10)
				syncToken := buildSyncToken("card", book.ID, book.UpdatedAt)
				res = h.appendMultistatusResponses(res, []response{addressBookCollectionResponse(href, book.Name, book.Description, principalHref, syncToken, ctag)})
				if depth == "infinity" && !h.multistatusBuildComplete(res) {
					res, err = b.appendAddressBookMembers(ctx, book, href, res)
					if err != nil {
						return nil, err
					}
				}
			}
		}
		return res, nil
	}

	segments, ok := propfindPathSegments(ctx, cleanPath, relPath)
	if !ok {
		return nil, http.ErrNotSupported
	}
	bookID, ok, err := h.resolveAddressBookID(ctx, user, strings.TrimSpace(segments[0]))
	if err != nil {
		if errors.Is(err, errAmbiguousAddressBook) {
			return nil, errAmbiguousAddressBook
		}
		return nil, http.ErrNotSupported
	}
	if !ok {
		return nil, http.ErrNotSupported
	}
	var book *store.AddressBook
	resourceName := ""
	memberReadable := true
	if len(segments) == 2 {
		resourceName, err = h.resolveMemberName(ctx, davPathAddressBook, bookID, segments[1])
		if err != nil {
			return nil, err
		}
		if resourceName == "" {
			return nil, http.ErrNotSupported
		}
		book, err = h.loadAddressBookForObjectRead(ctx, user, bookID, resourceName)
		if err != nil && isPrivilegeRefusal(err) {
			// A member the principal may not read is answered as an absent
			// one is, by the address book's own read decision.
			memberReadable = false
			book, err = h.loadAddressBookWithPrivilege(ctx, user, bookID, addressBookCollectionResourcePath(bookID), "read")
		}
	} else {
		book, err = h.loadAddressBookWithPrivilege(ctx, user, bookID, cleanPath, "read")
	}
	if err != nil {
		return nil, err
	}
	collectionHref := requestCollectionHref(cleanPath)
	if len(segments) == 2 {
		href := requestObjectHref(ctx, cleanPath)
		if !memberReadable {
			return append(res, response{Href: href, Status: httpStatusNotFound}), nil
		}
		contact, err := h.store.Contacts.GetByResourceName(ctx, book.ID, resourceName)
		if err != nil {
			return nil, err
		}
		if contact == nil {
			return append(res, response{Href: href, Status: httpStatusNotFound}), nil
		}
		return append(res, resourceResponse(href, addressBookResourcePropstat(contact.ETag, contact.RawVCard))), nil
	}
	href := collectionHref
	ctag := strconv.FormatInt(book.CTag, 10)
	syncToken := buildSyncToken("card", book.ID, book.UpdatedAt)
	principalHref := h.principalURL(user)
	res = h.appendMultistatusResponses(res, []response{addressBookCollectionResponse(href, book.Name, book.Description, principalHref, syncToken, ctag)})
	if depthIncludesChildren(depth) {
		return b.appendAddressBookMembers(ctx, book, ensureCollectionHref(href), res)
	}
	return res, nil
}

func (h *DavServer) canReadAddressBookCollection(ctx context.Context, user *store.User, book *store.AddressBook) (bool, error) {
	if book == nil {
		return false, nil
	}
	allowed, denied, err := h.addressBookPrivilegeDecision(ctx, user, book, addressBookCollectionResourcePath(book.ID), "read")
	if err != nil || allowed || denied {
		return allowed, err
	}
	return h == nil || h.store == nil || h.store.ACLEntries == nil, nil
}

// appendCalendarMembers appends the members of cal the user may read, in
// keyset pages of metadata. Their bodies are read only when the selection
// sends calendar data, in batches capped at reportBodyBatchBytes, and each
// page or batch is finished before the next is read.
func (b *propfindBuild) appendCalendarMembers(ctx context.Context, cal *store.CalendarAccess, baseHref string, responses []response) ([]response, error) {
	h := b.h
	kind := h.calendarMemberKind(b.user, cal)
	withData := b.dataSent(func(q *propfindPropQuery) bool { return q.CalendarData != nil })
	build := func(responses []response, events []store.Event) []response {
		return h.appendMultistatusResponses(responses, calendarResourceResponsesFilteredLimit(baseHref, events, calendarDataProjection{}, h.multistatusBuildLimit()-len(responses)))
	}
	return appendPropfindMembers(ctx, b, kind, withData, responses, build,
		func(ctx context.Context, afterID int64) ([]store.Event, error) {
			return h.store.Events.ListMetadataForCalendarPageAfter(ctx, cal.ID, afterID, multistatusPageSize, store.EventFilter{})
		}, func(e store.Event) int64 { return e.ID })
}

// appendAddressBookMembers is appendCalendarMembers for the contacts of book.
func (b *propfindBuild) appendAddressBookMembers(ctx context.Context, book *store.AddressBook, baseHref string, responses []response) ([]response, error) {
	h := b.h
	kind := h.addressBookMemberKind(b.user, book)
	withData := b.dataSent(func(q *propfindPropQuery) bool { return q.AddressData != nil })
	build := func(responses []response, contacts []store.Contact) []response {
		return h.appendMultistatusResponses(responses, addressBookResourceResponsesLimit(baseHref, contacts, h.multistatusBuildLimit()-len(responses)))
	}
	return appendPropfindMembers(ctx, b, kind, withData, responses, build,
		func(ctx context.Context, afterID int64) ([]store.Contact, error) {
			return h.store.Contacts.ListMetadataForBookPageAfter(ctx, book.ID, afterID, multistatusPageSize)
		}, func(c store.Contact) int64 { return c.ID })
}

// appendPropfindMembers pages a collection's members as metadata, keeps those
// kind decides the user may read, and appends their responses with build:
// from the metadata alone, or, withData, from their bodies read a capped
// batch at a time. Each page or batch is finished (flush) before the next
// read, so no more than one is held unfinished.
func appendPropfindMembers[T any](ctx context.Context, b *propfindBuild, kind memberKind[T], withData bool, responses []response, build func([]response, []T) []response, page func(context.Context, int64) ([]T, error), id func(T) int64) ([]response, error) {
	h := b.h
	afterID := int64(0)
	for !h.multistatusBuildComplete(responses) {
		rows, err := page(ctx, afterID)
		if err != nil {
			return nil, err
		}
		if len(rows) == 0 {
			break
		}
		if b.visit != nil {
			// A candidate walk is bounded by the rows it reads, not the
			// members it may read of them (propfindBuild.candidateRows).
			b.candidateRows += len(rows)
			if b.candidateRows > h.reportCandidateRowLimit() {
				return nil, errTooManyCandidateRows
			}
		}
		members, _, err := kind.readable(ctx, rows)
		if err != nil {
			return nil, err
		}
		// Members past the response limit are never answered, so their
		// bodies are not read.
		members = members[:min(len(members), h.multistatusBuildLimit()-len(responses))]
		if !withData {
			readable := make([]T, len(members))
			for i := range members {
				readable[i] = members[i].row
			}
			responses = build(responses, readable)
			if err := b.flush(ctx, responses); err != nil {
				return nil, err
			}
		} else {
			stream := newMemberBodyStream(kind, members, h.reportBodyBatchBytes())
			for !stream.done() {
				outcomes, err := stream.read(ctx)
				if err != nil {
					return nil, err
				}
				responses = build(responses, foundRows(outcomes))
				if err := b.flush(ctx, responses); err != nil {
					return nil, err
				}
			}
		}
		lastID := id(rows[len(rows)-1])
		if lastID <= afterID || len(rows) < multistatusPageSize {
			break
		}
		afterID = lastID
	}
	return responses, nil
}

func (h *DavServer) principalURL(user *store.User) string {
	return fmt.Sprintf("/dav/principals/%d/", user.ID)
}

func (h *DavServer) principalResponses(cleanPath, depth string, user *store.User) ([]response, error) {
	relPath := strings.Trim(strings.TrimPrefix(cleanPath, "/dav/principals"), "/")
	principalHref := ensureCollectionHref(h.principalURL(user))

	// Only the authenticated user's principal is exposed.
	if relPath == "" {
		collection := collectionResponse(ensureCollectionHref("/dav/principals"), "Principals")
		collection.Propstat[0].Prop.SupportedReportSet = &supportedReportSet{Reports: aclPrincipalCollectionSupportedReports()}
		res := []response{collection}
		if depthIncludesChildren(depth) {
			res = append(res, principalResponse(principalHref, user))
		}
		return res, nil
	}

	if relPath != fmt.Sprint(user.ID) && relPath != fmt.Sprint(user.ID)+"/" {
		return nil, store.ErrNotFound
	}

	return []response{principalResponse(principalHref, user)}, nil
}

// principalDisplayName returns a guaranteed non-empty display name for a
// principal. RFC 3744 §4 requires DAV:displayname on a principal to be a
// non-empty human-readable name, so fall back to the principal identifier when
// the user has neither a full name nor a login email.
func principalDisplayName(user *store.User) string {
	if name := strings.TrimSpace(user.DisplayName()); name != "" {
		return name
	}
	return fmt.Sprintf("Principal %d", user.ID)
}

func principalResponse(href string, user *store.User) response {
	p := prop{
		DisplayName:             stringPtr(principalDisplayName(user)),
		ResourceType:            &resourceType{Principal: &struct{}{}},
		PrincipalURL:            &hrefProp{Href: href},
		CurrentUserPrincipal:    &hrefProp{Href: href},
		CurrentUserPrincipalURL: &hrefProp{Href: href},
		CalendarHomeSet:         &hrefListProp{Href: []string{"/dav/calendars/"}},
		AddressbookHomeSet:      &hrefListProp{Href: []string{"/dav/addressbooks/"}},
		SupportedReportSet:      &supportedReportSet{Reports: aclResourceSupportedReports()},
	}
	return response{Href: href, Propstat: []propstat{{Prop: p, Status: httpStatusOK}}}
}

func rootCollectionResponse(href string, principalHref string) response {
	p := prop{
		DisplayName:             stringPtr("CalCard DAV"),
		ResourceType:            &resourceType{Collection: &struct{}{}},
		CurrentUserPrincipal:    &hrefProp{Href: principalHref},
		CurrentUserPrincipalURL: &hrefProp{Href: principalHref},
		SupportedReportSet:      combinedSupportedReports(),
	}
	return response{Href: href, Propstat: []propstat{{Prop: p, Status: httpStatusOK}}}
}
