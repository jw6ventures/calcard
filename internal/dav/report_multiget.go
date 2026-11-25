package dav

import "slices"

// multigetMembers are the distinct resources a calendar-multiget or
// addressbook-multiget names. Each is resolved once, from one read, and every
// href naming it is answered from that reading (RFC 4791 §7.9, RFC 6352 §8.7
// owe one DAV:response per href): an href repeated anywhere in the request
// costs no second read, and cannot be answered with two entity tags, or as
// both found and missing, by a resource written between two reads.
type multigetMembers[T any] struct {
	// names holds, per href, the resource name it resolves to in scope, or ""
	// for an href naming nothing in the collection the report runs against.
	names  []string
	byName map[string]*multigetMember[T]
	size   func(T) int
}

// multigetMember is one distinct resource a multiget names.
type multigetMember[T any] struct {
	// row is the resource as the metadata read found it, which a body read
	// replaces.
	row      T
	readable bool
	// queued is set once a batch has taken the member to be built.
	queued bool
	// built is the member's response, its href left for each href naming it
	// to set; nil once queued means the resource was gone when its body was
	// read.
	built *response
}

func newMultigetMembers[T any](names []string, size func(T) int) *multigetMembers[T] {
	return &multigetMembers[T]{names: names, byName: make(map[string]*multigetMember[T]), size: size}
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
func (m *multigetMembers[T]) add(name string, row T, readable bool) {
	m.byName[name] = &multigetMember[T]{row: row, readable: readable}
}

// nextBatch ends the batch of hrefs starting at start and returns the members
// its responses need built first, in href order: at most multistatusPageSize
// hrefs, and, when bodies are read, members whose bodies together stay within
// maxBytes, or one member larger than that. A member a previous batch built
// is not built again.
func (m *multigetMembers[T]) nextBatch(start int, bodies bool, maxBytes int) (int, []*multigetMember[T]) {
	var pending []*multigetMember[T]
	size := 0
	end := start
	for end < len(m.names) && end-start < multistatusPageSize {
		member := m.byName[m.names[end]]
		if member != nil && member.readable && !member.queued {
			next := 0
			if bodies {
				next = m.size(member.row)
			}
			if len(pending) > 0 && size+next > maxBytes {
				break
			}
			member.queued = true
			pending = append(pending, member)
			size += next
		}
		end++
	}
	return end, pending
}

// answer is the response for the href at index i, under responseHref, or
// false when that href names no resource the requester may read.
func (m *multigetMembers[T]) answer(i int, responseHref string) (response, bool) {
	member := m.byName[m.names[i]]
	if member == nil || !member.readable || member.built == nil {
		return response{}, false
	}
	resp := *member.built
	resp.Href = responseHref
	// Finishing rewrites a response's propstats in place, so each href gets
	// its own; the data they carry is shared.
	resp.Propstat = slices.Clone(resp.Propstat)
	return resp, true
}
