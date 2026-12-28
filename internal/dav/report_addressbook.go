package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"sync"

	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) addressBookReportResponses(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report *reportRequest, request *http.Request) (reportAnswer, error) {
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
	prepareCardFilter(filter)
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
	// A filter matching nothing examines as many contacts as one matching
	// everything, so the row budget is what bounds a query whose
	// response count never grows. A page reaching past the budget is trimmed
	// to what is left of it rather than dropped, so no candidate row the
	// budget allows goes unexamined -- dropping it would answer nothing at
	// all for a budget shorter than one page. The query then stops reading
	// and reports what it has under the §8.6.2 truncation marker.
	truncated, err := h.scanAddressBook(ctx, book.ID, rowLimit, query)
	if err != nil {
		return nil, err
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

// scanAddressBook pages through the metadata of the address book bookID for
// query, the row budget counting every row read. When the filter names terms
// a matching card's body holds (cardFilterBodyTerms), the store marks each
// row whose body may hold one, and the others, which the filter cannot
// match, are passed over without their bodies being read. They still count
// against the budget, so the rows a query examines and where it truncates
// are those of judging every card.
func (h *DavServer) scanAddressBook(ctx context.Context, bookID int64, rowLimit int, query *addressBookQueryRun) (bool, error) {
	more := func() bool { return query.matches < query.stopAfter }
	terms, ok := cardFilterBodyTerms(query.filter)
	if !ok {
		return pageThroughMetadata(ctx, rowLimit, overflowTrims, more,
			func(ctx context.Context, afterID int64, limit int) ([]store.Contact, error) {
				contacts, err := h.store.Contacts.ListMetadataForBookPageAfter(ctx, bookID, afterID, limit)
				if err != nil {
					return nil, fmt.Errorf("failed to list contacts: %w", err)
				}
				return contacts, nil
			},
			nil, func(contact store.Contact) int64 { return contact.ID }, query.page)
	}
	// The store judges the body of every row it returns, so a row past the
	// budget is looked for in metadata alone.
	return pageThroughMetadata(ctx, rowLimit, overflowTrims, more,
		func(ctx context.Context, afterID int64, limit int) ([]store.ContactTermRow, error) {
			rows, err := h.store.Contacts.ListMetadataForBookPageAfterWithTerms(ctx, bookID, afterID, limit, terms)
			if err != nil {
				return nil, fmt.Errorf("failed to list contacts: %w", err)
			}
			return rows, nil
		},
		func(ctx context.Context, afterID int64) (bool, error) {
			next, err := h.store.Contacts.ListMetadataForBookPageAfter(ctx, bookID, afterID, 1)
			if err != nil {
				return false, fmt.Errorf("failed to list contacts: %w", err)
			}
			return len(next) > 0, nil
		},
		func(row store.ContactTermRow) int64 { return row.ID },
		func(ctx context.Context, rows []store.ContactTermRow) error {
			candidates := make([]store.Contact, 0, len(rows))
			for _, row := range rows {
				if row.MayHoldTerm {
					candidates = append(candidates, row.Contact)
				}
			}
			return query.page(ctx, candidates)
		})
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
		return q.answer(ctx, readable)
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
				matches, err := contactMatchesCardFilter(ctx, card, q.filter)
				if err != nil {
					return err
				}
				if matches {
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
	return putRows(ctx, q.out, cards, q.href, func(href string, card store.Contact) (response, error) {
		return q.h.buildAddressObjectReportResponse(ctx, href, card, q.reqProp, q.addressDataReq)
	}, false)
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

// addressBookMultiGetReport answers an addressbook-multiget (RFC 6352 §8.7),
// which owes one DAV:response per DAV:href and states no truncation rule of its
// own -- §8.6.2 is scoped to addressbook-query -- so a list past what the
// server will answer is refused with the RFC 4918 capacity status. Each card
// the hrefs name is read and converted once, however many hrefs name it
// (answerMultiget).
func (h *DavServer) addressBookMultiGetReport(ctx context.Context, user *store.User, book *store.AddressBook, hrefs []string, cleanPath string, reqProp *reportProp, addressDataReq *addressDataQuery, request *http.Request) ([]response, error) {
	targetResourceName := ""
	if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Domain == davPathAddressBook && target.Resource {
		targetResourceName = target.ResourceName
	}
	books := sync.OnceValues(func() ([]store.AddressBook, error) {
		return h.ownAddressBooks(ctx, user)
	})
	return answerMultiget(ctx, h, multigetSpec[store.Contact]{
		hrefs:          hrefs,
		collectionHref: requestCollectionHref(cleanPath),
		resolveHref: func(href string) (resolvedObjectHref, bool) {
			return h.resolveAddressBookHrefForRequest(href, request)
		},
		segmentNames: func(ctx context.Context, segment string) (bool, error) {
			return h.addressBookSegmentNames(ctx, user, segment, book.ID, books)
		},
		memberNames: func(ctx context.Context, memberSegments []string) (map[string]string, error) {
			return h.resolveMemberNames(ctx, davPathAddressBook, book.ID, memberSegments)
		},
		inScope: func(name string) bool { return multigetHrefInScope(targetResourceName, name) },
		kind:    h.addressBookMemberKind(user, book),
		list: func(ctx context.Context, names []string) ([]store.Contact, error) {
			contacts, err := h.store.Contacts.ListMetadataByResourceNames(ctx, book.ID, names)
			if err != nil {
				return nil, fmt.Errorf("failed to fetch contacts: %w", err)
			}
			return contacts, nil
		},
		nameOf: contactResourceName,
		out:    h.newReportResponseBuilder(h.newReportResponseFinisher(user, propertySelector{Prop: reqProp}, false, addressDataReq, false)),
		build: func(href string, contact store.Contact) (response, error) {
			return h.buildAddressObjectReportResponse(ctx, href, contact, reqProp, addressDataReq)
		},
		withBodies: addressDataBuilt(reqProp, addressDataReq),
	})
}

// addressBookSegmentNames reports whether segment names the address book
// bookID; an absent or ambiguous segment names none. The hrefs of one multiget
// share books, so that their segments, however many differ, cost one read of
// user's address books.
func (h *DavServer) addressBookSegmentNames(ctx context.Context, user *store.User, segment string, bookID int64, books func() ([]store.AddressBook, error)) (bool, error) {
	id, ok, err := h.resolveAddressBookIDIn(ctx, user, segment, books)
	if err != nil {
		if collectionSegmentUnresolved(err) {
			return false, nil
		}
		return false, err
	}
	return ok && id == bookID, nil
}

func (h *DavServer) addressBookSyncCollection(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report *reportRequest) (reportAnswer, error) {
	return h.syncCollectionAnswer(report, syncKindAddressBook, book.ID, book.UpdatedAt, func(position syncPosition, limit int) ([]response, string, error) {
		return h.addressBookSyncPage(ctx, user, book, principalHref, cleanPath, report, position, limit)
	})
}

// addressBookSyncPage reports up to limit changes of the address book's change
// stream after position, on the terms calendarSyncPage reports a calendar's.
//
// A contact the requester cannot read, or could not when it was deleted, is
// never named, not even as removed: a change to one that the client may hold
// refuses the token instead (hidesHeldChange), and the client's full
// resynchronization reconciles what it lost. A contact or tombstone whose name
// has no path of its own (addressableMemberName) is not one the requester was
// denied: no href names it for anyone, so it is passed over without refusing
// the token, and the cursor still moves past it.
func (h *DavServer) addressBookSyncPage(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report *reportRequest, position syncPosition, limit int) ([]response, string, error) {
	page, err := h.store.Contacts.ListChangesAfter(ctx, book.ID, position.after, !position.fresh, limit)
	if err != nil {
		return nil, "", fmt.Errorf("failed to list contact changes: %w", err)
	}
	members := addressableMembers(page.Members, contactResourceName)
	kind := h.addressBookMemberKind(user, book)
	contacts, access, err := kind.readable(ctx, members)
	if err != nil {
		return nil, "", err
	}
	for i, contact := range members {
		if access[i] != memberAccessGranted && position.hidesHeldChange(contact.LastModified) {
			return nil, "", errInvalidSyncToken
		}
	}

	collectionHref := requestCollectionHref(cleanPath)
	syncToken := buildSyncToken(syncKindAddressBook, book.ID, book.UpdatedAt)
	addressDataReq := reportAddressData(report)
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(user, propertySelector{Prop: report.Prop}, false, addressDataReq, false))
	if !page.More {
		collection := addressBookCollectionResponse(collectionHref, book.Label(), book.Description, principalHref, syncToken, strconv.FormatInt(book.CTag, 10))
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

	removals, err := h.addressBookSyncRemovals(ctx, user, book, collectionHref, page.Removals, position)
	if err != nil {
		return nil, "", err
	}
	responses = append(responses, removals...)

	if page.More {
		responses = append(responses, syncTruncationMarker(collectionHref))
		syncToken = buildSyncPageToken(syncKindAddressBook, book.ID, position, page.Last)
	}
	return responses, syncToken, nil
}

// addressBookSyncRemovals reports the contacts tombstones name as removed, on
// the terms addressBookSyncPage gives for those the requester was denied.
func (h *DavServer) addressBookSyncRemovals(ctx context.Context, user *store.User, book *store.AddressBook, collectionHref string, tombstones []store.DeletedResource, position syncPosition) ([]response, error) {
	tombstones = addressableMembers(tombstones, deletedResourceName)
	access, err := authorizeDeletedMembers(ctx, h, user, book.UserID, addressBookCollectionResourcePath(book.ID), tombstones, addressBookMemberPolicy, "read")
	if err != nil {
		return nil, err
	}
	var responses []response
	removed := make(map[string]struct{}, len(tombstones))
	for i, tombstone := range tombstones {
		if access[i] != memberAccessGranted {
			if position.hidesHeldChange(tombstone.DeletedAt) {
				return nil, errInvalidSyncToken
			}
			continue
		}
		href := addressObjectHref(collectionHref, deletedResourceName(tombstone))
		if _, ok := removed[href]; ok {
			continue
		}
		removed[href] = struct{}{}
		responses = append(responses, deletedResponse(href))
	}
	return responses, nil
}

// addAddressBookSyncMembers adds the responses of a sync page's readable
// contacts to out until the multistatus ceiling is passed. The request's
// snapshot holds every contact the change stream listed, so none is ever
// omitted: one the body read cannot find fails the page rather than letting
// its token advance past a change the client never saw (RFC 6578 §3.4,
// §3.6).
func (h *DavServer) addAddressBookSyncMembers(ctx context.Context, kind memberKind[store.Contact], out *reportResponseBuilder, collectionHref string, members []store.Contact, reqProp *reportProp, addressDataReq *addressDataQuery) error {
	put := func(contacts []store.Contact) error {
		return putRows(ctx, out, contacts, func(contact store.Contact) string {
			return addressObjectHref(collectionHref, contactResourceName(contact))
		}, func(href string, contact store.Contact) (response, error) {
			return h.buildAddressObjectReportResponse(ctx, href, contact, reqProp, addressDataReq)
		}, true)
	}
	return addSyncMembers(ctx, h, kind, out, members, addressDataBuilt(reqProp, addressDataReq), put, put)
}
