package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

// addressDataForReport is addressDataForQuery for a REPORT: the conversion to a
// requested vCard version runs under the request's context, so a report whose
// client went away or whose deadline passed stops converting and reports the
// context's error. It reports false, with no error, for the
// CARDDAV:supported-address-data-conversion precondition.
func addressDataForReport(ctx context.Context, raw string, query *addressDataQuery) (string, bool, error) {
	if query == nil {
		return raw, true, nil
	}
	version := strings.TrimSpace(query.Version)
	if version == "" {
		return raw, true, nil
	}
	converted, err := convertVCardVersionContext(ctx, raw, version)
	switch {
	case err == nil:
		return converted, true, nil
	case errors.Is(err, errVCardConversionRefused):
		return "", false, nil
	default:
		return "", false, err
	}
}

func (h *DavServer) addressBookReportResponses(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report reportRequest, request *http.Request) (reportAnswer, error) {
	addressDataReq := reportAddressData(report)
	switch report.XMLName.Local {
	case "addressbook-multiget":
		res, err := h.addressBookMultiGetReport(ctx, user, book, report.Hrefs, cleanPath, report.Prop, addressDataReq, request)
		return reportAnswer{responses: res}, err
	case "addressbook-query":
		res, err := h.addressBookQuery(ctx, user, book, cleanPath, report.CardFilter, report.Prop, addressDataReq, report.Limit)
		return reportAnswer{responses: res}, err
	case "sync-collection":
		return h.addressBookSyncCollection(ctx, user, book, principalHref, cleanPath, report)
	default:
		// RFC 3253 §3.6: unknown report types must be refused, not answered
		// with a full dump of the collection.
		return reportAnswer{}, errUnsupportedReport
	}
}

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
	// the query finds, so only those are certain to reach the answer and only
	// they are charged to the byte budget as they are built. The at most two
	// responses past it may still be trimmed away; the encoder bounds them.
	certain := h.maxReportResponses() - 1
	if clientLimit > 0 && clientLimit < certain {
		certain = clientLimit
	}
	budget := h.newMultistatusByteBudget()
	truncated := false
	scanned := 0
	var responses []response
	afterID := int64(0)
	for len(responses) < stopAfter {
		contacts, err := h.store.Contacts.ListForBookPageAfter(ctx, book.ID, afterID, multistatusPageSize)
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
		resourceNames := make([]string, 0, len(contacts))
		for _, contact := range contacts {
			resourceNames = append(resourceNames, contactResourceName(contact))
		}
		entriesByPath, err := h.prefetchAddressBookACLEntries(ctx, user, book.ID, resourceNames)
		if err != nil {
			return nil, err
		}
		decider := newBatchedObjectACLDecider(user, book.UserID, addressBookCollectionResourcePath(book.ID), entriesByPath)
		for _, contact := range contacts {
			resourceName := contactResourceName(contact)
			if !canReadAddressBookContactWithDecider(resourceName, decider) || !contactMatchesCardFilter(contact, filter) {
				continue
			}
			href := addressObjectHref(baseHref, resourceName)
			resp, err := h.buildAddressObjectReportResponse(ctx, href, contact, reqProp, addressDataReq)
			if err != nil {
				return nil, err
			}
			if len(responses) < certain {
				if err := budget.spend(resp); err != nil {
					return nil, err
				}
			}
			responses = append(responses, resp)
			if len(responses) >= stopAfter {
				break
			}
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
			Status: "HTTP/1.1 507 Insufficient Storage",
			Error:  &responseError{NumberOfMatchesWithinLimits: &struct{}{}},
		})
	}
	return h.finishReportResponses(ctx, user, responses, propertySelector{Prop: reqProp}, false, addressDataReq)
}

// addressBookObjectQuery answers the report RFC 6352 §8.6 serves on an address
// object resource, which is one read of the resource the Request-URI names. The
// collection path above cannot serve it: paging the whole book to find one
// contact spends the candidate-row budget on rows the report can never answer
// over, so a book past that budget would answer the §8.6.2 truncation marker
// instead of the resource asked for. It is the CardDAV counterpart of
// calendarObjectQuery.
func (h *DavServer) addressBookObjectQuery(ctx context.Context, user *store.User, book *store.AddressBook, href, resourceName string, filter *cardFilter, reqProp *reportProp, addressDataReq *addressDataQuery) ([]response, error) {
	contact, err := h.store.Contacts.GetByResourceName(ctx, book.ID, resourceName)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch contact: %w", err)
	}
	var responses []response
	if contact != nil && contactMatchesCardFilter(*contact, filter) {
		visible, err := h.filterReadableAddressBookContacts(ctx, user, book, []store.Contact{*contact})
		if err != nil {
			return nil, err
		}
		for _, readable := range visible {
			resp, err := h.buildAddressObjectReportResponse(ctx, href, readable, reqProp, addressDataReq)
			if err != nil {
				return nil, err
			}
			responses = append(responses, resp)
		}
	}
	return h.finishReportResponses(ctx, user, responses, propertySelector{Prop: reqProp}, false, addressDataReq)
}

func (h *DavServer) addressBookMultiGetReport(ctx context.Context, user *store.User, book *store.AddressBook, hrefs []string, cleanPath string, reqProp *reportProp, addressDataReq *addressDataQuery, request *http.Request) ([]response, error) {
	if len(hrefs) == 0 {
		return nil, fmt.Errorf("href required")
	}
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
	resolvedHrefs := make([]resolvedObjectHref, len(hrefs))
	resolvedOK := make([]bool, len(hrefs))
	resourceNames := make([]string, 0, len(hrefs))
	seenNames := make(map[string]struct{}, len(hrefs))
	for i, href := range hrefs {
		resolved, ok := h.resolveAddressBookHrefForRequest(href, request)
		if ok {
			name, err := h.resolveMemberName(ctx, davPathAddressBook, bookID, resolved.MemberSegment)
			if err != nil {
				return nil, err
			}
			resolved.ResourceName = name
		}
		resolvedHrefs[i], resolvedOK[i] = resolved, ok
		if !ok {
			continue
		}
		if _, seen := seenNames[resolved.ResourceName]; seen {
			continue
		}
		seenNames[resolved.ResourceName] = struct{}{}
		resourceNames = append(resourceNames, resolved.ResourceName)
	}
	entriesByPath, err := h.prefetchAddressBookACLEntries(ctx, user, bookID, resourceNames)
	if err != nil {
		return nil, err
	}
	decider := newBatchedObjectACLDecider(user, book.UserID, addressBookCollectionResourcePath(book.ID), entriesByPath)
	// Memoize collection-segment resolution: a multiget of hundreds of hrefs
	// otherwise issues one segment lookup per href.
	type segmentResolution struct {
		id int64
		ok bool
	}
	segmentIDs := make(map[string]segmentResolution)
	resolveSegment := func(segment string) (int64, bool) {
		if resolution, ok := segmentIDs[segment]; ok {
			return resolution.id, resolution.ok
		}
		id, ok, err := h.resolveAddressBookID(ctx, user, segment)
		resolution := segmentResolution{id: id, ok: ok && err == nil}
		segmentIDs[segment] = resolution
		return resolution.id, resolution.ok
	}
	answer := func(i int, contactsByName map[string]*store.Contact) (response, error) {
		resolved := resolvedHrefs[i]
		responseHref := multiGetFallbackHref(hrefs[i], resolved.Path, requestCollectionHref(cleanPath))
		// RFC 6352 §8.7: every requested href needs a DAV:response, so an
		// unresolvable or out-of-scope one reports 404 under the best href the
		// request gives us instead of being dropped.
		notFound := response{Href: responseHref, Status: httpStatusNotFound}
		if !resolvedOK[i] {
			return notFound, nil
		}
		if id, ok := resolveSegment(resolved.Segment); !ok || id != bookID {
			return notFound, nil
		}
		c := contactsByName[resolved.ResourceName]
		if c == nil ||
			(targetResourceName != "" && resolved.ResourceName != targetResourceName) ||
			!canReadAddressBookContactWithDecider(resolved.ResourceName, decider) {
			return notFound, nil
		}
		return h.buildAddressObjectReportResponse(ctx, responseHref, *c, reqProp, addressDataReq)
	}
	// The contacts are batch-read a page of hrefs at a time, one query per page
	// rather than one per href, and every response is charged to the byte
	// budget as it is built: a multiget naming thousands of near-maximum cards
	// stops with the encoder's 507 once what it has built already passes the
	// multistatus ceiling, before it reads or converts the rest.
	budget := h.newMultistatusByteBudget()
	responses := make([]response, 0, len(hrefs))
	for start := 0; start < len(hrefs); start += multistatusPageSize {
		end := min(start+multistatusPageSize, len(hrefs))
		pageNames := make([]string, 0, end-start)
		pageSeen := make(map[string]struct{}, end-start)
		for i := start; i < end; i++ {
			if !resolvedOK[i] {
				continue
			}
			name := resolvedHrefs[i].ResourceName
			if _, seen := pageSeen[name]; seen {
				continue
			}
			pageSeen[name] = struct{}{}
			pageNames = append(pageNames, name)
		}
		var contacts []store.Contact
		if len(pageNames) > 0 {
			contacts, err = h.store.Contacts.ListByResourceNames(ctx, bookID, pageNames)
			if err != nil {
				return nil, fmt.Errorf("failed to fetch contacts: %w", err)
			}
		}
		contactsByName := make(map[string]*store.Contact, len(contacts))
		for i := range contacts {
			contactsByName[contactResourceName(contacts[i])] = &contacts[i]
		}
		for i := start; i < end; i++ {
			resp, err := answer(i, contactsByName)
			if err != nil {
				return nil, err
			}
			if err := budget.spend(resp); err != nil {
				return nil, err
			}
			responses = append(responses, resp)
		}
	}
	return h.finishReportResponses(ctx, user, responses, propertySelector{Prop: reqProp}, false, addressDataReq)
}

func (h *DavServer) addressBookSyncCollection(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report reportRequest) (reportAnswer, error) {
	position, err := parseStoredSyncPosition(report.SyncToken, "card", book.ID)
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
// would restart a listing that reaches the same contact again.
func (h *DavServer) addressBookSyncPage(ctx context.Context, user *store.User, book *store.AddressBook, principalHref, cleanPath string, report reportRequest, position syncPosition, limit int) ([]response, string, error) {
	page, err := h.store.Contacts.ListChangesAfter(ctx, book.ID, position.after, !position.fresh, limit)
	if err != nil {
		return nil, "", fmt.Errorf("failed to list contact changes: %w", err)
	}
	contacts, err := h.filterReadableAddressBookContacts(ctx, user, book, page.Members)
	if err != nil {
		return nil, "", err
	}
	if !position.listing && len(contacts) != len(page.Members) {
		return nil, "", errInvalidSyncToken
	}

	collectionHref := requestCollectionHref(cleanPath)
	syncToken, _ := h.addressBookSyncTokenValue(book)
	responses := make([]response, 0, len(contacts)+len(page.Removals)+1)
	if !page.More {
		responses = append(responses, addressBookCollectionResponse(collectionHref, book.Name, book.Description, principalHref, syncToken, strconv.FormatInt(book.CTag, 10)))
	}
	addressDataReq := reportAddressData(report)
	// The page is read whole, but its contacts are converted and kept only
	// while what they carry fits the multistatus ceiling. A page whose built
	// responses already pass it stops there: fitSyncPage cannot encode it
	// whatever follows, so it reads a smaller page, scaled by the leading
	// responses that fitted -- which are these same responses, built the same
	// way -- and the rest of this page is never converted.
	budget := h.newMultistatusByteBudget()
	for _, contact := range contacts {
		href := addressObjectHref(collectionHref, contactResourceName(contact))
		resp, err := h.buildAddressObjectReportResponse(ctx, href, contact, report.Prop, addressDataReq)
		if err != nil {
			return nil, "", err
		}
		responses = append(responses, resp)
		if budget.spend(resp) != nil {
			break
		}
	}

	if len(page.Removals) > 0 {
		names := make([]string, len(page.Removals))
		for i, tombstone := range page.Removals {
			names[i] = deletedResourceName(tombstone)
		}
		entriesByPath, err := h.prefetchAddressBookACLEntries(ctx, user, book.ID, names)
		if err != nil {
			return nil, "", err
		}
		decider := newBatchedObjectACLDecider(user, book.UserID, addressBookCollectionResourcePath(book.ID), entriesByPath)
		removed := make(map[string]struct{}, len(names))
		for _, name := range names {
			if !canReadAddressBookContactWithDecider(name, decider) {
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

	responses, err = h.finishReportResponses(ctx, user, responses, propertySelector{Prop: report.Prop}, false, addressDataReq)
	if err != nil {
		return nil, "", err
	}
	if page.More {
		responses = append(responses, syncTruncationMarker(collectionHref))
		syncToken = buildSyncPageToken("card", book.ID, position, page.Last)
	}
	return responses, syncToken, nil
}
