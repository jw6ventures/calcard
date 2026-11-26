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
	member   reportMember[T]
	readable bool
	// firstHref is the response href of the first href naming the member,
	// which its response is built and finished under.
	firstHref string
	// loaded is set once the member's body has been read, or its response
	// readied without one; gone once that read no longer found it readable.
	loaded bool
	gone   bool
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
func (m *multigetMembers[T]) add(name string, member reportMember[T], readable bool) {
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
func (m *multigetMembers[T]) readableMembers() []reportMember[T] {
	members := make([]reportMember[T], len(m.order))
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
	if member.gone {
		return r.out.putFinished(response{Href: responseHref, Status: httpStatusNotFound})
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
				if !outcome.found {
					read.gone = true
					continue
				}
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
				readied.row = readied.member.row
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
