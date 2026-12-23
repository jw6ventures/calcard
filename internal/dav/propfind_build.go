package dav

import (
	"context"
	"net/http"
	"path"
	"strings"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// depthIncludesChildren reports whether a PROPFIND depth asks for a
// collection's members. Depth: infinity includes them at every level; the
// builders that own multi-level hierarchies additionally recurse when the
// depth is "infinity".
func depthIncludesChildren(depth string) bool {
	return depth == "1" || depth == depthInfinity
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
	// projection is the RFC 4791 §9.6 selection a candidate walk renders the
	// calendar data of the members its visitor keeps with, each bounded by
	// what projectionBudget has left (projectedCalendarMembers). A build that
	// is not a walk leaves it zero, which projects nothing.
	projection       calendarDataProjection
	projectionBudget *multistatusByteBudget
	// budget is nil for a build whose result is not itself the answer.
	budget propfindBudget
	// strip removes what DAV:allprop keeps out of the hierarchy built.
	strip func([]response)
	// finished is how many leading responses are in final form.
	finished int
	// visit, when set, makes the build a candidate walk
	// (walkPropfindCandidates): each batch is handed to visit as built, with
	// the bodies that finish its matches, and then kept as its href alone.
	visit func(ctx context.Context, batch []response, bodies candidateBodies) error
	// bodies, set while a candidate walk whose selection sends member data
	// flushes a page of members, reads the bodies of the matches among them.
	bodies candidateBodies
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
// and nothing is decorated or projected: each batch of responses is handed to
// visit as it is built, carrying only the properties the builders set, and is
// then kept as its href alone, so the walk holds one batch of candidates
// however many it visits. The bodies visit is handed finish the candidates it
// keeps: where req, the selection the kept candidates are answered with,
// sends member data (dataSent), they read the stored bodies of the members
// kept and of no other candidate, and render calendar data through
// projection, one member at a time against what budget, the answer's, has
// left. A walk that reaches the response limit, or the candidate row limit,
// cannot visit every candidate, and is refused with errTooManyCandidateRows
// rather than answered from the ones it reached.
func (h *DavServer) walkPropfindCandidates(ctx context.Context, reqPath, depth string, user *store.User, req *propfindRequest, projection calendarDataProjection, budget *multistatusByteBudget, visit func(ctx context.Context, batch []response, bodies candidateBodies) error) error {
	b := &propfindBuild{h: h, user: user, req: req, projection: projection, projectionBudget: budget, visit: visit}
	_, err := b.build(ctx, reqPath, depth)
	return err
}

// candidateBodies finishes the candidates a visitor keeps of the batch it was
// handed, named by their positions in it in ascending order, by handing them
// to finish a run at a time, each member among them carrying its stored
// body. Bodies are read in batches capped at reportBodyBatchBytes, and each
// run is finished before the next batch is read.
type candidateBodies func(ctx context.Context, kept []int, finish func(ctx context.Context, run []response) error) error

// memberRebuild builds the responses the answer sends of kept members, one
// for each row in order, from the rows as their bodies were read.
type memberRebuild[T any] func(ctx context.Context, rows []T) ([]response, error)

// candidatesAsBuilt is the candidateBodies of a batch whose candidates carry
// all the answer sends of them: it finishes the kept ones in one run.
func candidatesAsBuilt(batch []response) candidateBodies {
	return func(ctx context.Context, kept []int, finish func(ctx context.Context, run []response) error) error {
		if len(kept) == 0 {
			return nil
		}
		run := make([]response, len(kept))
		for i, at := range kept {
			run[i] = batch[at]
		}
		return finish(ctx, run)
	}
}

// memberCandidateBodies is the candidateBodies of a batch whose responses,
// from first on, were built from the metadata of members, one each: a kept
// member is rebuilt from its row as the body read finds it, every other kept
// candidate is finished as built. A member is known by its position, not its
// href, which two rows can share: a legacy row stored without a resource name
// answers under its UID, which may be another row's resource name.
func memberCandidateBodies[T any](h *DavServer, kind memberKind[T], rebuild memberRebuild[T], members []T, batch []response, first int) candidateBodies {
	return func(ctx context.Context, kept []int, finish func(ctx context.Context, run []response) error) error {
		run := make([]response, len(kept))
		var matched []T
		for i, at := range kept {
			run[i] = batch[at]
			if at >= first {
				matched = append(matched, members[at-first])
			}
		}
		stream := newMemberBodyStream(kind, matched, h.reportBodyBatchBytes())
		start := 0
		for !stream.done() {
			outcomes, err := stream.read(ctx)
			if err != nil {
				return err
			}
			rebuilt, err := rebuild(ctx, foundRows(outcomes))
			if err != nil {
				return err
			}
			end := start
			for _, resp := range rebuilt {
				for kept[end] < first {
					end++
				}
				run[end] = resp
				end++
			}
			if err := finish(ctx, run[start:end]); err != nil {
				return err
			}
			start = end
		}
		if start == len(run) {
			return nil
		}
		return finish(ctx, run[start:])
	}
}

// generatedCandidateBodies is memberCandidateBodies for members generated
// rather than read, whose rows are whole as built: the kept ones are rebuilt
// from them and finished, with every other kept candidate, in one run.
func generatedCandidateBodies[T any](rebuild memberRebuild[T], members []T, batch []response, first int) candidateBodies {
	return func(ctx context.Context, kept []int, finish func(ctx context.Context, run []response) error) error {
		if len(kept) == 0 {
			return nil
		}
		run := make([]response, len(kept))
		var matched []T
		var places []int
		for i, at := range kept {
			run[i] = batch[at]
			if at >= first {
				matched = append(matched, members[at-first])
				places = append(places, i)
			}
		}
		rebuilt, err := rebuild(ctx, matched)
		if err != nil {
			return err
		}
		for i, place := range places {
			run[place] = rebuilt[i]
		}
		return finish(ctx, run)
	}
}

func (b *propfindBuild) build(ctx context.Context, reqPath, depth string) ([]response, error) {
	h, user := b.h, b.user
	cleanPath := path.Clean(reqPath)
	if !strings.HasPrefix(cleanPath, davRootPath) {
		return nil, http.ErrNotSupported
	}

	var responses []response
	var err error
	switch {
	case cleanPath == davRootPath:
		b.strip = func(responses []response) {
			stripCalendarAllprop(responses)
			stripAddressBookAllprop(responses)
			stripPrincipalAllprop(responses)
		}
		responses, err = b.rootResponses(ctx, cleanPath, depth)
	case strings.HasPrefix(cleanPath, principalPrefix):
		b.strip = stripPrincipalAllprop
		responses, err = h.principalResponses(ctx, cleanPath, depth, user)
	case strings.HasPrefix(cleanPath, calendarPrefix):
		b.strip = stripCalendarAllprop
		responses, err = b.calendarResponses(ctx, cleanPath, depth, nil)
		responses, err = b.lockNullFallback(ctx, cleanPath, responses, err)
		if err == nil {
			responses, err = h.appendLockNullMembers(ctx, user, cleanPath, depth, responses)
		}
	case strings.HasPrefix(cleanPath, addressBookPrefix):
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
	principalHref := aclutil.PrincipalHref(user.ID)
	res := []response{rootCollectionResponse(ensureCollectionHref(cleanPath), principalHref)}
	switch depth {
	case "1":
		res = h.appendMultistatusResponses(res, []response{
			collectionResponse(ensureCollectionHref(calendarPrefix), "Calendars"),
			collectionResponse(ensureCollectionHref(addressBookPrefix), "Address Books"),
			principalResponse(ensureCollectionHref(principalHref), user, user),
		})
	case depthInfinity:
		// Recurse into each home set; their builders emit the collection
		// response followed by every member.
		var err error
		res, err = b.calendarResponses(ctx, calendarPrefix, depth, res)
		if err != nil {
			return nil, err
		}
		res, err = h.appendLockNullMembers(ctx, user, calendarPrefix, depth, res)
		if err != nil {
			return nil, err
		}
		if !h.multistatusBuildComplete(res) {
			res, err = b.addressBookResponses(ctx, addressBookPrefix, depth, res)
			if err != nil {
				return nil, err
			}
			res, err = h.appendLockNullMembers(ctx, user, addressBookPrefix, depth, res)
			if err != nil {
				return nil, err
			}
		}
		if !h.multistatusBuildComplete(res) {
			res = h.appendMultistatusResponses(res, []response{principalResponse(ensureCollectionHref(principalHref), user, user)})
		}
	}
	return res, nil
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
		b.finishAllprop(batch)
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

// finishAllprop reduces batch to its DAV:allprop answer, with what the
// request's DAV:include adds to it.
func (b *propfindBuild) finishAllprop(batch []response) {
	var built []prop
	if b.req.Include != nil {
		built = make([]prop, len(batch))
		for i := range batch {
			if len(batch[i].Propstat) != 0 {
				built[i] = batch[i].Propstat[0].Prop
			}
		}
	}
	if b.strip != nil {
		b.strip(batch)
	}
	for i := range built {
		batch[i] = includePropfindProperties(batch[i], built[i], b.req)
	}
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
	bodies := b.bodies
	if bodies == nil {
		bodies = candidatesAsBuilt(batch)
	}
	if err := b.visit(ctx, batch, bodies); err != nil {
		return err
	}
	for i := range batch {
		batch[i] = response{Href: batch[i].Href, Status: batch[i].Status}
	}
	return nil
}

// dataSent reports whether the build sends the stored data of members, which
// are then read with their bodies: a selection naming calendar-data or
// address-data where they are properties (expand-property, principal-match;
// PROPFIND suppresses them), or none at all, which builds every property.
// DAV:allprop strips the data, DAV:propname sends no values, and a candidate
// walk reads the bodies of the candidates its visitor keeps alone
// (memberCandidateBodies).
func (b *propfindBuild) dataSent(named func(*propfindPropQuery) bool) bool {
	if b.req == nil {
		return b.visit == nil
	}
	return !b.req.suppressData && b.req.Prop != nil && named(b.req.Prop)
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

// appendPropfindMembers pages a collection's members as metadata, keeps those
// kind decides the user may read, and appends their responses with build:
// from the metadata alone, or, withData, from their bodies read a capped
// batch at a time. Each page or batch is finished (flush) before the next
// read, so no more than one is held unfinished. A candidate walk visits each
// page as metadata, withData reading the bodies of the members its visitor
// keeps and answering them with rebuild, or with build where rebuild is nil.
func appendPropfindMembers[T any](ctx context.Context, b *propfindBuild, kind memberKind[T], withData bool, responses []response, build func([]response, []T) []response, rebuild memberRebuild[T], page func(context.Context, int64) ([]T, error), id func(T) int64) ([]response, error) {
	h := b.h
	if rebuild == nil {
		rebuild = func(_ context.Context, rows []T) ([]response, error) { return build(nil, rows), nil }
	}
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
		if !withData || b.visit != nil {
			built := len(responses)
			responses = build(responses, members)
			if withData {
				// The batch the flush below visits is every response built
				// since the last flush, the members' from built on.
				b.bodies = memberCandidateBodies(h, kind, rebuild, members, responses[b.finished:], built-b.finished)
			}
			err := b.flush(ctx, responses)
			b.bodies = nil
			if err != nil {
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
