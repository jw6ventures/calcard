package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) addressBookReportResponses(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report reportRequest, request *http.Request) (reportAnswer, error) {
	addressDataReq := reportAddressData(report)
	switch report.XMLName.Local {
	case reportNameAddressbookMultiget:
		res, err := h.addressBookMultiGetReport(ctx, user, book, report.Hrefs, cleanPath, report.Prop, addressDataReq, request)
		return reportAnswer{responses: res}, err
	case reportNameAddressbookQuery:
		res, err := h.addressBookQuery(ctx, user, book, cleanPath, report.CardFilter, report.Prop, addressDataReq, report.Limit)
		return reportAnswer{responses: res}, err
	case reportNameSyncCollection:
		return h.addressBookSyncCollection(ctx, user, book, principalHref, cleanPath, report)
	default:
		// RFC 3253 §3.6: unknown report types must be refused, not answered
		// with a full dump of the collection.
		return reportAnswer{}, errUnsupportedReport
	}
}

// addressBookQuery answers an addressbook-query run against a collection
// (RFC 6352 §8.6). The collection is read in keyset pages of metadata, and a
// readable card's stored body is read, in batches sized by
// reportBodyBatchBytes, only when a prop-filter must judge it or its address
// data is sent. Each response is built in the form the answer carries it and
// charged to the multistatus byte budget before it is kept, and a card's body
// is dropped once its response is built.
func (h *DavServer) addressBookQuery(ctx context.Context, user *store.User, book *store.AddressBook, cleanPath string, filter *cardFilter, reqProp *reportProp, addressDataReq *addressDataQuery, limit *addressbookLimit) ([]response, error) {
	if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Domain == davPathAddressBook && target.Resource {
		return h.addressBookObjectQuery(ctx, user, book, requestObjectHref(ctx, cleanPath), target.ResourceName, filter, reqProp, addressDataReq)
	}
	baseHref := requestCollectionHref(cleanPath)
	// The §8.6.2 truncation marker names the Request-URI, which is this
	// collection: cleanPath has had any trailing slash cleaned off it, and a
	// collection href carries one.
	requestHref := baseHref
	stopAfter := h.multistatusBuildLimit()
	clientLimit := 0
	if limit != nil && limit.NResults > 0 {
		clientLimit = limit.NResults
		if clientLimit < stopAfter-1 {
			stopAfter = clientLimit + 1
		}
	}
	rowLimit := h.reportCandidateRowLimit()
	// The trims below keep at least this many leading matches whatever else
	// the query finds, so only those are certain to reach the answer and are
	// built and charged to the byte budget as they match. At most one match
	// past them is held pending, its card kept but no response built for it:
	// it reaches the answer only when no further match follows, which the
	// query learns by counting the next match without building it, and only
	// then is its response built, decorated and charged. A pending match the
	// truncation marker replaces therefore reads none of its properties, so
	// one too large for the answer cannot fail a query that would not carry it.
	certain := h.maxReportResponses() - 1
	if clientLimit > 0 && clientLimit < certain {
		certain = clientLimit
	}
	query := h.newAddressBookQueryRun(user, book, filter, reqProp, addressDataReq, func(contact store.Contact) string {
		return addressObjectHref(baseHref, contactResourceName(contact))
	}, stopAfter, certain)
	truncated := false
	scanned := 0
	afterID := int64(0)
	for query.matches < stopAfter {
		contacts, err := h.store.Contacts.ListMetadataForBookPageAfter(ctx, book.ID, afterID, multistatusPageSize)
		if err != nil {
			return nil, fmt.Errorf("failed to list contacts: %w", err)
		}
		if len(contacts) == 0 {
			break
		}
		// A filter matching nothing costs the same parse per contact as one
		// matching everything, so the row budget is what bounds a query whose
		// response count never grows. A page reaching past the budget is trimmed
		// to what is left of it rather than dropped, so no candidate row the
		// budget allows goes unexamined -- dropping it would answer nothing at
		// all for a budget shorter than one page. The query then stops reading
		// and reports what it has under the §8.6.2 truncation marker.
		scanned += len(contacts)
		if scanned > rowLimit {
			contacts = contacts[:len(contacts)-(scanned-rowLimit)]
			truncated = true
			if len(contacts) == 0 {
				break
			}
		}
		if err := query.page(ctx, contacts); err != nil {
			return nil, err
		}
		if truncated {
			break
		}
		lastID := contacts[len(contacts)-1].ID
		if lastID <= afterID || len(contacts) < multistatusPageSize {
			break
		}
		afterID = lastID
	}
	if !truncated {
		if err := query.includePending(ctx); err != nil {
			return nil, err
		}
	}
	responses := query.out.responses
	// A match counted but never built lies past every response the answer
	// could carry, so the answer is truncated.
	if query.matches > len(responses) {
		truncated = true
	}
	// RFC 6352 §8.6.2 covers a limit the client asked for and a limit the server
	// imposes "to limit the amount of work expended in processing a query" with
	// one answer: a 207 whose DAV:response for the Request-URI carries 507 and
	// the DAV:number-of-matches-within-limits precondition, beside the partial
	// results. §8.6.2 excludes that marker from a client-requested count, so the
	// client limit trims to itself; the server's own response ceiling counts
	// every DAV:response it returns, so the matches are capped one slot short of
	// it to leave the marker room.
	if clientLimit > 0 && len(responses) > clientLimit {
		responses = responses[:clientLimit]
		truncated = true
	}
	if maxResponses := h.maxReportResponses(); len(responses) >= maxResponses {
		if len(responses) > maxResponses {
			truncated = true
		}
		if truncated {
			responses = responses[:maxResponses-1]
		}
	}
	if truncated {
		responses = append(responses, response{
			Href:   requestHref,
			Status: httpStatusInsufficientStorage,
			Error:  &responseError{NumberOfMatchesWithinLimits: &struct{}{}},
		})
	}
	return responses, nil
}

// addressBookQueryRun is one addressbook-query over a collection's pages.
type addressBookQueryRun struct {
	h      *DavServer
	kind   memberKind[store.Contact]
	filter *cardFilter
	// filterReadsBody says whether the filter has a prop-filter to judge a
	// card's body by; without one every readable card matches.
	filterReadsBody bool
	reqProp         *reportProp
	addressDataReq  *addressDataQuery
	// dataBuilt says whether a response carries the card's data
	// (addressDataBuilt).
	dataBuilt bool
	href      func(store.Contact) string
	// stopAfter is how many matches the query looks for, certain how many of
	// them reach the answer whatever follows.
	stopAfter int
	certain   int
	matches   int
	// pending is the match after the certain ones, held unbuilt until the
	// query knows whether it reaches the answer (includePending).
	pending *store.Contact
	out     *reportResponseBuilder
}

func (h *DavServer) newAddressBookQueryRun(user *store.User, book *store.AddressBook, filter *cardFilter, reqProp *reportProp, addressDataReq *addressDataQuery, href func(store.Contact) string, stopAfter, certain int) *addressBookQueryRun {
	return &addressBookQueryRun{
		h:               h,
		kind:            h.addressBookMemberKind(user, book),
		filter:          filter,
		filterReadsBody: filter != nil && len(filter.PropFilter) > 0,
		reqProp:         reqProp,
		addressDataReq:  addressDataReq,
		dataBuilt:       addressDataBuilt(reqProp, addressDataReq),
		href:            href,
		stopAfter:       stopAfter,
		certain:         certain,
		out:             h.newReportResponseBuilder(h.newReportResponseFinisher(user, propertySelector{Prop: reqProp}, false, addressDataReq, false)),
	}
}

// page answers the cards of one metadata page. A card's body is read only
// when a prop-filter must judge it or its address
// data is sent; a batch is judged whole before any of it is converted.
func (q *addressBookQueryRun) page(ctx context.Context, contacts []store.Contact) error {
	readable, _, err := q.kind.readable(ctx, contacts)
	if err != nil {
		return err
	}
	if !q.filterReadsBody && !q.dataBuilt {
		rows := make([]store.Contact, len(readable))
		for i := range readable {
			rows[i] = readable[i].row
		}
		return q.answer(ctx, rows)
	}
	bodies := newMemberBodyStream(q.kind, readable, q.h.reportBodyBatchBytes())
	for !bodies.done() && q.matches < q.stopAfter {
		outcomes, err := bodies.read(ctx)
		if err != nil {
			return err
		}
		cards := foundRows(outcomes)
		if q.filterReadsBody {
			matched := cards[:0]
			for _, card := range cards {
				if contactMatchesCardFilter(card, q.filter) {
					matched = append(matched, card)
				}
			}
			cards = matched
		}
		if err := q.answer(ctx, cards); err != nil {
			return err
		}
	}
	return nil
}

// answer settles matched cards in order, up to the matches the query looks
// for: those certain to reach the answer are built, finished and charged to
// the byte budget; the one match after them, when the query looks past it,
// is held as the pending card without being built; any match past that is
// only counted, since it can only tell the query it was truncated.
func (q *addressBookQueryRun) answer(ctx context.Context, cards []store.Contact) error {
	cards = cards[:min(len(cards), max(q.stopAfter-q.matches, 0))]
	build := min(len(cards), max(q.certain-q.matches, 0))
	if err := q.build(ctx, cards[:build]); err != nil {
		return err
	}
	q.matches += build
	rest := cards[build:]
	if len(rest) > 0 && q.matches == q.certain && q.stopAfter > q.certain+1 {
		// cards may alias the batch the stream reuses, so the pending card is
		// copied out of it.
		pending := rest[0]
		q.pending = &pending
	}
	q.matches += len(rest)
	return nil
}

// build builds, finishes and charges the responses of cards in order, reading
// their decoration in one pass first.
func (q *addressBookQueryRun) build(ctx context.Context, cards []store.Contact) error {
	if len(cards) == 0 {
		return nil
	}
	hrefs := make([]string, len(cards))
	for i := range hrefs {
		hrefs[i] = q.href(cards[i])
	}
	if err := q.out.prepare(ctx, hrefs); err != nil {
		return err
	}
	for i, card := range cards {
		resp, err := q.h.buildAddressObjectReportResponse(ctx, hrefs[i], card, q.reqProp, q.addressDataReq)
		if err != nil {
			return err
		}
		if err := q.out.put(ctx, resp); err != nil {
			return err
		}
	}
	return nil
}

// includePending builds the pending match into the answer when no match
// followed it, the only case in which the answer carries it; a query that
// counted a further match leaves it to the truncation marker unbuilt. The
// caller calls it once the scan is over and was not cut short by the row
// budget, which truncates the answer too.
func (q *addressBookQueryRun) includePending(ctx context.Context) error {
	if q.pending == nil || q.matches != q.certain+1 {
		return nil
	}
	pending := *q.pending
	q.pending = nil
	return q.build(ctx, []store.Contact{pending})
}

// addressBookObjectQuery answers the report RFC 6352 §8.6 serves on an address
// object resource, which is one read of the resource the Request-URI names. The
// collection path above cannot serve it: paging the whole book to find one
// contact spends the candidate-row budget on rows the report can never answer
// over, so a book past that budget would answer the §8.6.2 truncation marker
// instead of the resource asked for. It is the CardDAV counterpart of
// calendarObjectQuery, and reads the card as a collection query does: its
// metadata decided first, its body read from the same snapshot.
func (h *DavServer) addressBookObjectQuery(ctx context.Context, user *store.User, book *store.AddressBook, href, resourceName string, filter *cardFilter, reqProp *reportProp, addressDataReq *addressDataQuery) ([]response, error) {
	contacts, err := h.store.Contacts.ListMetadataByResourceNames(ctx, book.ID, []string{resourceName})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch contact: %w", err)
	}
	query := h.newAddressBookQueryRun(user, book, filter, reqProp, addressDataReq, func(store.Contact) string { return href }, 1, 1)
	if err := query.page(ctx, contacts); err != nil {
		return nil, err
	}
	return query.out.responses, nil
}

func (h *DavServer) addressBookMultiGetReport(ctx context.Context, user *store.User, book *store.AddressBook, hrefs []string, cleanPath string, reqProp *reportProp, addressDataReq *addressDataQuery, request *http.Request) ([]response, error) {
	// RFC 6352 §8.7 owes one DAV:response per DAV:href and states no truncation
	// rule of its own -- §8.6.2 is scoped to addressbook-query -- so a list past
	// what the server will answer is refused with the RFC 4918 capacity status
	// rather than trimmed, which would present the leading hrefs as the whole
	// answer.
	if len(hrefs) > h.multigetHrefLimit() {
		return nil, errTooManyHrefs
	}
	bookID := book.ID
	targetResourceName := ""
	if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Domain == davPathAddressBook && target.Resource {
		targetResourceName = target.ResourceName
	}
	// Memoize collection-segment resolution: a multiget of hundreds of hrefs
	// otherwise issues one segment lookup per href. Only answers are kept; a
	// failed lookup ends the report.
	type segmentResolution struct {
		id int64
		ok bool
	}
	segmentIDs := make(map[string]segmentResolution)
	segmentNamesBook := func(segment string) (bool, error) {
		resolution, cached := segmentIDs[segment]
		if !cached {
			id, ok, err := h.resolveAddressBookID(ctx, user, segment)
			if err != nil && !collectionSegmentUnresolved(err) {
				return false, err
			}
			resolution = segmentResolution{id: id, ok: ok && err == nil}
			segmentIDs[segment] = resolution
		}
		return resolution.ok && resolution.id == bookID, nil
	}
	// An href is in scope when it names this address book -- an absent or
	// ambiguous collection segment names none -- and, for an address object
	// Request-URI, that object. Scope is settled before any member name is
	// resolved or contact read, so an href into another collection costs no
	// member lookup in this one, and a failed collection lookup is answered as
	// the server failure it is rather than as a member 404.
	resolvedHrefs := make([]resolvedObjectHref, len(hrefs))
	names := make([]string, len(hrefs))
	for i, href := range hrefs {
		resolved, ok := h.resolveAddressBookHrefForRequest(href, request)
		resolvedHrefs[i] = resolved
		if !ok {
			continue
		}
		inBook, err := segmentNamesBook(resolved.Segment)
		if err != nil {
			return nil, err
		}
		if !inBook {
			continue
		}
		name, err := h.resolveMemberName(ctx, davPathAddressBook, bookID, resolved.MemberSegment)
		if err != nil {
			return nil, err
		}
		resolved.ResourceName = name
		resolvedHrefs[i] = resolved
		if targetResourceName != "" && name != targetResourceName {
			continue
		}
		names[i] = name
	}
	// Each card the hrefs name is read once for the whole request -- its
	// metadata first, and its body only when address data is sent, in bounded
	// batches from the request's snapshot as the hrefs naming it are answered
	// -- and converted once, however many hrefs name it.
	kind := h.addressBookMemberKind(user, book)
	members := newMultigetMembers[store.Contact](names)
	if err := h.readAddressBookMultigetMembers(ctx, book, kind, members); err != nil {
		return nil, err
	}
	responseHref := func(i int) string {
		return multiGetFallbackHref(hrefs[i], resolvedHrefs[i].Path, requestCollectionHref(cleanPath))
	}
	members.settle(responseHref)
	// Every response is finished and charged to the byte budget as it is
	// built: a multiget naming thousands of near-maximum cards stops with the
	// encoder's 507 once what it has built already passes the multistatus
	// ceiling, before it reads or converts the rest.
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(user, propertySelector{Prop: reqProp}, false, addressDataReq, false))
	run := &multigetRun[store.Contact]{
		members: members,
		out:     out,
		build: func(href string, contact store.Contact) (response, error) {
			return h.buildAddressObjectReportResponse(ctx, href, contact, reqProp, addressDataReq)
		},
	}
	if addressDataBuilt(reqProp, addressDataReq) {
		run.bodies = newMemberBodyStream(kind, members.readableMembers(), h.reportBodyBatchBytes())
	}
	for i := range hrefs {
		var err error
		if names[i] == "" {
			// RFC 6352 §8.7: every requested href needs a DAV:response, so an
			// unresolvable or out-of-scope one reports 404 under the best href
			// the request gives us instead of being dropped.
			err = out.putFinished(response{Href: responseHref(i), Status: httpStatusNotFound})
		} else {
			err = run.respond(ctx, i, responseHref(i))
		}
		if err != nil {
			return nil, err
		}
	}
	return out.responses, nil
}

// readAddressBookMultigetMembers reads the metadata of every card an
// addressbook-multiget names, a batch of names at a time, and decides once
// whether the requester may read each.
func (h *DavServer) readAddressBookMultigetMembers(ctx context.Context, book *store.AddressBook, kind memberKind[store.Contact], members *multigetMembers[store.Contact]) error {
	names := members.distinctNames()
	for start := 0; start < len(names); start += multistatusPageSize {
		contacts, err := h.store.Contacts.ListMetadataByResourceNames(ctx, book.ID, names[start:min(start+multistatusPageSize, len(names))])
		if err != nil {
			return fmt.Errorf("failed to fetch contacts: %w", err)
		}
		if len(contacts) == 0 {
			continue
		}
		access, err := kind.authorize(ctx, contacts)
		if err != nil {
			return err
		}
		for i, contact := range contacts {
			members.add(contactResourceName(contact), reportMember[store.Contact]{row: contact}, access[i] == memberAccessGranted)
		}
	}
	return nil
}

func (h *DavServer) addressBookSyncCollection(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report reportRequest) (reportAnswer, error) {
	position, err := parseStoredSyncPosition(report.SyncToken, syncKindAddressBook, book.ID)
	if err != nil {
		return reportAnswer{}, err
	}
	if position.fresh {
		position.anchor = book.UpdatedAt
	}
	if !h.syncTokenAnswerable(position.anchor, book.UpdatedAt) {
		return reportAnswer{}, errInvalidSyncToken
	}
	limit, err := h.syncPageLimit(report.SyncLimit)
	if err != nil {
		return reportAnswer{}, err
	}
	answer, err := h.fitSyncPage(limit, func(limit int) ([]response, string, error) {
		return h.addressBookSyncPage(ctx, user, book, principalHref, cleanPath, report, position, limit)
	})
	if err != nil {
		return reportAnswer{}, err
	}
	if !h.syncTokenAnswerable(position.anchor, book.UpdatedAt) {
		return reportAnswer{}, errInvalidSyncToken
	}
	return answer, nil
}

// addressBookSyncPage reports up to limit changes of the address book's change
// stream after position, on the terms calendarSyncPage reports a calendar's.
//
// A contact the requester cannot read is never named, not even as removed:
// reporting the change since a client's token refuses the token instead, and
// the client's full resynchronization reconciles what it lost. A listing
// leaves such contacts out, as its first page does, since a refusal there
// would restart a listing that reaches the same contact again. A contact or
// tombstone whose name has no path of its own (addressableMemberName) is not
// one the requester was denied: no href names it for anyone, so it is passed
// over without refusing the token, and the cursor still moves past it.
func (h *DavServer) addressBookSyncPage(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report reportRequest, position syncPosition, limit int) ([]response, string, error) {
	page, err := h.store.Contacts.ListChangesAfter(ctx, book.ID, position.after, !position.fresh, limit)
	if err != nil {
		return nil, "", fmt.Errorf("failed to list contact changes: %w", err)
	}
	members := addressableMembers(page.Members, contactResourceName)
	kind := h.addressBookMemberKind(user, book)
	contacts, _, err := kind.readable(ctx, members)
	if err != nil {
		return nil, "", err
	}
	if !position.listing && len(contacts) != len(members) {
		return nil, "", errInvalidSyncToken
	}

	collectionHref := requestCollectionHref(cleanPath)
	syncToken := buildSyncToken(syncKindAddressBook, book.ID, book.UpdatedAt)
	addressDataReq := reportAddressData(report)
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(user, propertySelector{Prop: report.Prop}, false, addressDataReq, false))
	if !page.More {
		collection := addressBookCollectionResponse(collectionHref, book.Name, book.Description, principalHref, syncToken, strconv.FormatInt(book.CTag, 10))
		if err := out.add(ctx, []response{collection}); err != nil && !errors.Is(err, errMultistatusTooLarge) {
			return nil, "", err
		}
	}
	// The page's contacts are read without their bodies. Their responses are
	// built, converted and kept one at a time -- the bodies read in bounded
	// batches when address data is sent -- only while what they carry fits
	// the multistatus ceiling. A page whose responses pass it stops there:
	// fitSyncPage cannot encode it whatever follows, so it reads a smaller
	// page, scaled by the leading responses that fitted -- which are these
	// same responses, built the same way -- and the rest of this page is never
	// read or converted.
	if err := h.addAddressBookSyncMembers(ctx, kind, out, collectionHref, contacts, report.Prop, addressDataReq); err != nil {
		return nil, "", err
	}
	if out.overflowed {
		return nil, "", &syncPageOverflow{fitted: len(out.responses)}
	}
	responses := out.responses

	var names []string
	for _, tombstone := range page.Removals {
		if name := deletedResourceName(tombstone); addressableMemberName(name) {
			names = append(names, name)
		}
	}
	if len(names) > 0 {
		collectionPath := addressBookCollectionResourcePath(book.ID)
		entriesByPath, err := h.prefetchMemberACLEntries(ctx, user, collectionPath, names)
		if err != nil {
			return nil, "", err
		}
		decider := newBatchedObjectACLDecider(user, book.UserID, collectionPath, entriesByPath)
		removed := make(map[string]struct{}, len(names))
		for _, name := range names {
			if decider.member(addressBookMemberPolicy, name, "read") != memberAccessGranted {
				if position.listing {
					continue
				}
				return nil, "", errInvalidSyncToken
			}
			href := addressObjectHref(collectionHref, name)
			if _, ok := removed[href]; ok {
				continue
			}
			removed[href] = struct{}{}
			responses = append(responses, deletedResponse(href))
		}
	}

	if page.More {
		responses = append(responses, syncTruncationMarker(collectionHref))
		syncToken = buildSyncPageToken(syncKindAddressBook, book.ID, position, page.Last)
	}
	return responses, syncToken, nil
}

// addAddressBookSyncMembers adds the responses of a sync page's readable
// contacts to out until the multistatus ceiling is passed. The request's
// snapshot holds every contact the change stream listed, so none is ever
// omitted: one the body read cannot find fails the page rather than letting
// its token advance past a change the client never saw (RFC 6578 §3.4,
// §3.6).
func (h *DavServer) addAddressBookSyncMembers(ctx context.Context, kind memberKind[store.Contact], out *reportResponseBuilder, collectionHref string, members []reportMember[store.Contact], reqProp *reportProp, addressDataReq *addressDataQuery) error {
	put := func(contacts []store.Contact) error {
		hrefs := make([]string, len(contacts))
		for i := range contacts {
			hrefs[i] = addressObjectHref(collectionHref, contactResourceName(contacts[i]))
		}
		if err := out.prepare(ctx, hrefs); err != nil {
			if errors.Is(err, errMultistatusTooLarge) {
				return nil
			}
			return err
		}
		for i, contact := range contacts {
			resp, err := h.buildAddressObjectReportResponse(ctx, hrefs[i], contact, reqProp, addressDataReq)
			if err == nil {
				err = out.put(ctx, resp)
			}
			if errors.Is(err, errMultistatusTooLarge) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		return nil
	}
	if !addressDataBuilt(reqProp, addressDataReq) {
		for start := 0; start < len(members) && !out.overflowed; start += multistatusPageSize {
			batch := members[start:min(start+multistatusPageSize, len(members))]
			contacts := make([]store.Contact, len(batch))
			for i := range batch {
				contacts[i] = batch[i].row
			}
			if err := put(contacts); err != nil {
				return err
			}
		}
		return nil
	}
	bodies := newMemberBodyStream(kind, members, h.reportBodyBatchBytes())
	for !bodies.done() && !out.overflowed {
		outcomes, err := bodies.read(ctx)
		if err != nil {
			return err
		}
		if err := put(foundRows(outcomes)); err != nil {
			return err
		}
	}
	return nil
}
