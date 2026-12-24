package dav

import (
	"context"
	"fmt"
)

// multigetMembers are the distinct resources a calendar-multiget or
// addressbook-multiget names. Each is resolved once, from one read, and every
// href naming it is answered from that reading (RFC 4791 §7.9, RFC 6352 §8.7
// owe one DAV:response per href): an href repeated anywhere in the request
// costs no second read and no second build, and cannot be answered with two
// entity tags, or as both found and missing, by a resource written between
// two reads.
type multigetMembers[T any] struct {
	// names holds, per href, the resource name it resolves to in scope, or ""
	// for an href naming nothing in the collection the report runs against.
	names  []string
	byName map[string]*multigetMember[T]
	// order lists the readable members in the order the hrefs first name
	// them, which is the order their bodies are read and their responses
	// built in.
	order []*multigetMember[T]
}

// multigetMember is one distinct resource a multiget names.
type multigetMember[T any] struct {
	// member is the resource as the metadata read found and decided it.
	member   T
	readable bool
	// firstHref is the response href of the first href naming the member,
	// which its response is built and finished under.
	firstHref string
	// loaded is set once the member's body has been read, or its response
	// readied without one.
	loaded bool
	// row is the member as its body read found it, dropped once its
	// response is built.
	row T
	// built is the member's finished response, its href set per href naming
	// it.
	built *response
}

func newMultigetMembers[T any](names []string) *multigetMembers[T] {
	return &multigetMembers[T]{names: names, byName: make(map[string]*multigetMember[T])}
}

// distinctNames lists each in-scope resource name once, in the order the
// hrefs first name it.
func (m *multigetMembers[T]) distinctNames() []string {
	seen := make(map[string]struct{}, len(m.names))
	var distinct []string
	for _, name := range m.names {
		if name == "" {
			continue
		}
		if _, ok := seen[name]; ok {
			continue
		}
		seen[name] = struct{}{}
		distinct = append(distinct, name)
	}
	return distinct
}

// add records a resource the metadata read found under name.
func (m *multigetMembers[T]) add(name string, member T, readable bool) {
	m.byName[name] = &multigetMember[T]{member: member, readable: readable}
}

// settle orders the readable members by the first href naming each, whose
// response href responseHref gives.
func (m *multigetMembers[T]) settle(responseHref func(i int) string) {
	for i, name := range m.names {
		member := m.byName[name]
		if name == "" || member == nil || !member.readable || member.firstHref != "" {
			continue
		}
		member.firstHref = responseHref(i)
		m.order = append(m.order, member)
	}
}

// readableMembers lists the readable members in order.
func (m *multigetMembers[T]) readableMembers() []T {
	members := make([]T, len(m.order))
	for i, member := range m.order {
		members[i] = member.member
	}
	return members
}

// multigetRun answers a multiget's hrefs in order. A member's body is read
// in the bounded batch that reaches it, and its response built, finished and
// charged when the first href naming it is answered; every later href naming
// it is answered from that one build and charged again, since each is a
// response of its own in the answer. The run stops at the first response past
// the multistatus byte budget, before it reads or projects what follows.
type multigetRun[T any] struct {
	members *multigetMembers[T]
	out     *reportResponseBuilder
	// bodies streams the readable members' bodies in order; nil when the
	// answer carries no body, and the members' metadata rows are built from.
	bodies *memberBodyStream[T]
	// readied counts the members of order a body-less run has readied.
	readied int
	// build builds a member's response under href, before it is finished.
	build func(href string, row T) (response, error)
}

// respond answers the href at index i under responseHref.
func (r *multigetRun[T]) respond(ctx context.Context, i int, responseHref string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	member := r.members.byName[r.members.names[i]]
	if member == nil || !member.readable {
		return r.out.putFinished(response{Href: responseHref, Status: httpStatusNotFound})
	}
	if err := r.load(ctx, member); err != nil {
		return err
	}
	if member.built == nil {
		resp, err := r.build(member.firstHref, member.row)
		if err != nil {
			return err
		}
		finished, err := r.out.finish(ctx, resp)
		if err != nil {
			return err
		}
		member.built = &finished
		var none T
		member.row = none
	}
	resp := *member.built
	resp.Href = responseHref
	return r.out.putFinished(resp)
}

// load reads the batches of members up to member, and readies the
// decoration of each batch's responses in one pass.
func (r *multigetRun[T]) load(ctx context.Context, member *multigetMember[T]) error {
	for !member.loaded {
		var batch []*multigetMember[T]
		if r.bodies != nil {
			outcomes, err := r.bodies.read(ctx)
			if err != nil {
				return err
			}
			if len(outcomes) == 0 {
				return fmt.Errorf("multiget member %q was never read", member.firstHref)
			}
			for _, outcome := range outcomes {
				read := r.members.order[outcome.member]
				read.loaded = true
				read.row = outcome.row
				batch = append(batch, read)
			}
		} else {
			end := min(r.readied+multistatusPageSize, len(r.members.order))
			if end == r.readied {
				return fmt.Errorf("multiget member %q was never readied", member.firstHref)
			}
			for _, readied := range r.members.order[r.readied:end] {
				readied.loaded = true
				readied.row = readied.member
				batch = append(batch, readied)
			}
			r.readied = end
		}
		hrefs := make([]string, len(batch))
		for i, loaded := range batch {
			hrefs[i] = loaded.firstHref
		}
		if err := r.out.prepare(ctx, hrefs); err != nil {
			return err
		}
	}
	return nil
}

// multigetSpec is what answerMultiget needs of one multiget kind.
type multigetSpec[T any] struct {
	hrefs []string
	// collectionHref is the last-resort href of a 404 response.
	collectionHref string
	resolveHref    func(href string) (resolvedObjectHref, bool)
	// segmentNames reports whether a collection segment names the collection
	// the report runs against.
	segmentNames func(ctx context.Context, segment string) (bool, error)
	// memberNames resolves member segments of that collection to the resource
	// names they reach, keyed by segment.
	memberNames func(ctx context.Context, memberSegments []string) (map[string]string, error)
	// inScope reports whether a resolved member name is one the Request-URI
	// admits (multigetHrefInScope).
	inScope func(name string) bool
	kind    memberKind[T]
	// list reads the metadata of the named members, wrapping its own error.
	list   func(ctx context.Context, names []string) ([]T, error)
	nameOf func(T) string
	out    *reportResponseBuilder
	build  func(href string, row T) (response, error)
	// withBodies says whether a response carries the member's stored data,
	// so its body is read.
	withBodies bool
}

// answerMultiget answers a calendar-multiget or addressbook-multiget. RFC 4791
// §7.9 and RFC 6352 §8.7 owe one DAV:response per DAV:href, named by the href
// the client sent, so an href list past what the server will answer is
// refused rather than trimmed (a trimmed list would present the leading hrefs
// as the whole answer), and an unresolvable or out-of-scope href reports 404
// under the best href the request gives instead of being dropped.
//
// An href is in scope when it names this collection -- an absent or ambiguous
// collection segment names none -- and, for an object Request-URI, that
// object. Scope is settled before any member name is resolved or member read,
// so an href into another collection costs no member lookup in this one, and
// a failed collection lookup is answered as the server failure it is rather
// than as a member 404. Each resource the hrefs name is read once for the
// whole request: its metadata and ACL entries in batches, and its stored body
// only when it is sent, in bounded batches from the request's snapshot as the
// hrefs naming it are answered. Every response is finished and charged to the
// byte budget as it is built, so a multiget naming thousands of large members
// stops with the encoder's 507 once what it has built passes the multistatus
// ceiling, before it reads or projects what follows.
func answerMultiget[T any](ctx context.Context, h *DavServer, spec multigetSpec[T]) ([]response, error) {
	if len(spec.hrefs) > h.multigetHrefLimit() {
		return nil, errTooManyHrefs
	}
	resolved, names, err := resolveMultigetHrefs(ctx, spec)
	if err != nil {
		return nil, err
	}
	members := newMultigetMembers[T](names)
	if err := readMultigetMembers(ctx, spec.kind, spec.list, spec.nameOf, members); err != nil {
		return nil, err
	}
	responseHref := func(i int) string {
		return multiGetFallbackHref(spec.hrefs[i], resolved[i].Path, spec.collectionHref)
	}
	members.settle(responseHref)
	run := &multigetRun[T]{members: members, out: spec.out, build: spec.build}
	if spec.withBodies {
		run.bodies = newMemberBodyStream(spec.kind, members.readableMembers(), h.reportBodyBatchBytes())
	}
	for i := range spec.hrefs {
		var err error
		if names[i] == "" {
			err = spec.out.putFinished(response{Href: responseHref(i), Status: httpStatusNotFound})
		} else {
			err = run.respond(ctx, i, responseHref(i))
		}
		if err != nil {
			return nil, err
		}
	}
	return spec.out.responses, nil
}

// resolveMultigetHrefs resolves each href, and names the resource it reaches
// or "" for an href out of scope (multigetMembers.names). The hrefs' member
// names are resolved together, once every collection segment is settled.
func resolveMultigetHrefs[T any](ctx context.Context, spec multigetSpec[T]) ([]resolvedObjectHref, []string, error) {
	resolved := make([]resolvedObjectHref, len(spec.hrefs))
	var inCollection []int
	var memberSegments []string
	for i, href := range spec.hrefs {
		target, ok := spec.resolveHref(href)
		resolved[i] = target
		if !ok {
			continue
		}
		matches, err := spec.segmentNames(ctx, target.Segment)
		if err != nil {
			return nil, nil, err
		}
		if matches {
			inCollection = append(inCollection, i)
			memberSegments = append(memberSegments, target.MemberSegment)
		}
	}
	memberNames, err := spec.memberNames(ctx, memberSegments)
	if err != nil {
		return nil, nil, err
	}
	names := make([]string, len(spec.hrefs))
	for _, i := range inCollection {
		name := memberNames[resolved[i].MemberSegment]
		resolved[i].ResourceName = name
		if spec.inScope(name) {
			names[i] = name
		}
	}
	return resolved, names, nil
}

// readMultigetMembers reads the metadata of every resource a multiget names,
// a batch of names at a time, and decides once whether the requester may read
// each.
func readMultigetMembers[T any](ctx context.Context, kind memberKind[T], list func(context.Context, []string) ([]T, error), nameOf func(T) string, members *multigetMembers[T]) error {
	names := members.distinctNames()
	for start := 0; start < len(names); start += multistatusPageSize {
		rows, err := list(ctx, names[start:min(start+multistatusPageSize, len(names))])
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			continue
		}
		access, err := kind.authorize(ctx, rows)
		if err != nil {
			return err
		}
		for i, row := range rows {
			members.add(nameOf(row), row, access[i] == memberAccessGranted)
		}
	}
	return nil
}
