package dav

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) reportBirthdayCalendar(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath, targetResource string, report reportRequest) {
	if calendarQueryExcludedByDepth(r, report, targetResource) {
		h.writeReportMultiStatus(w, r, report.XMLName.Local, nil, "")
		return
	}
	if report.XMLName.Local == reportNameFreeBusyQuery {
		// Out of Depth reach the report publishes nothing, so the collection is
		// not generated at all -- the stored path answers §7.10's empty
		// VFREEBUSY without a read, and a budget this request cannot spend must
		// not refuse it either.
		var freeBusyData string
		if freeBusyExcludedByDepth(r, report) {
			freeBusyData = newFreeBusyAccumulator(report.TimeRange).text()
		} else {
			var err error
			freeBusyData, err = h.birthdayFreeBusy(r.Context(), user.ID, report.TimeRange)
			if err != nil {
				h.writeReportFailure(w, r, report.XMLName.Local, err)
				return
			}
		}
		if h.reportDeadlineExpired(w, r, report.XMLName.Local) || !h.requireRequestPreconditions(w, r) {
			return
		}
		w.Header().Set("Content-Type", "text/calendar")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(freeBusyData))
		return
	}

	responses, syncToken, err := h.birthdayCalendarReportResponses(r.Context(), user, aclutil.PrincipalHref(user.ID), cleanPath, targetResource, report, r)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "calendar object not found", http.StatusNotFound)
			return
		}
		h.writeReportFailure(w, r, report.XMLName.Local, err)
		return
	}
	h.writeReportMultiStatus(w, r, report.XMLName.Local, responses, syncToken)
}

// birthdayCalendarReportResponses runs one REPORT against the virtual birthday
// collection. targetResource names a single generated resource when the
// Request-URI is an object resource rather than the collection.
//
// The collection is generated from the user's contacts read as metadata, not
// their stored cards, and each event is generated, judged, projected and
// charged to the multistatus byte budget one at a time, as a stored
// collection's members are answered: no report holds the whole generated
// collection, and one whose answer passes the ceiling stops there.
func (h *DavServer) birthdayCalendarReportResponses(ctx context.Context, user *store.User, principalHref, cleanPath, targetResource string, report reportRequest, request *http.Request) ([]response, string, error) {
	switch report.XMLName.Local {
	case reportNameCalendarMultiget, reportNameCalendarQuery, reportNameSyncCollection:
	default:
		// RFC 3253 §3.6: unknown report types must be refused, not answered
		// with a full dump of the collection. Refused ahead of the read as
		// well, so an unknown report neither generates the collection nor
		// answers a capacity failure in place of the refusal it is owed.
		return nil, "", errUnsupportedReport
	}
	state, err := h.birthdayCollectionState(ctx, user.ID)
	if err != nil {
		return nil, "", fmt.Errorf("failed to read birthday collection state: %w", err)
	}
	if report.XMLName.Local == reportNameSyncCollection && report.SyncToken != "" {
		return h.birthdayCalendarSyncFromToken(ctx, user, principalHref, cleanPath, state, report)
	}
	contacts, err := h.listBoundedBirthdayContacts(ctx, user.ID)
	if err != nil {
		if errors.Is(err, errTooManyCandidateRows) {
			// The row budget refuses the read this collection is generated
			// from, which is a capacity failure of the whole report. §7.8 gives
			// calendar-query the DAV:number-of-matches-within-limits
			// postcondition for one; §7.9 and RFC 6578 give the other two
			// reports none, so they keep the RFC 4918 capacity status.
			if report.XMLName.Local == reportNameCalendarQuery {
				return nil, "", errNumberOfMatchesExceeded
			}
			return nil, "", err
		}
		return nil, "", fmt.Errorf("failed to generate birthday events: %w", err)
	}
	source := birthdaySource{contacts: contacts, year: birthdayGenerationYear()}
	// Response hrefs are built from the collection, so an object-resource
	// Request-URI narrows the candidate set instead of moving the base href.
	collectionPath := cleanPath
	if targetResource != "" {
		i, ok := source.index()[targetResource]
		if !ok {
			// RFC 4791 §7: the Request-URI names no resource here, so there is
			// nothing for the report to run against.
			return nil, "", store.ErrNotFound
		}
		source.contacts = source.contacts[i : i+1]
		collectionPath = birthdayCalendarHref()
	}

	switch report.XMLName.Local {
	case reportNameCalendarMultiget:
		res, err := h.birthdayCalendarMultiGet(ctx, user, source, report.Hrefs, collectionPath, targetResource, report.selector, birthdayCalendarDataProjection(ctx, report), request)
		return res, "", err
	case reportNameCalendarQuery:
		res, err := h.birthdayCalendarQuery(ctx, user, source, collectionPath, report)
		return res, "", err
	case reportNameSyncCollection:
		return h.birthdayCalendarSync(ctx, user, source, principalHref, cleanPath, state, report)
	default:
		// Unreachable: the guard above refuses every other report type.
		return nil, "", errUnsupportedReport
	}
}

// birthdaySource is the user's contacts the generated collection is built
// from, generating each event only when it is reached.
type birthdaySource struct {
	contacts []store.Contact
	year     int
}

// each generates the collection's events in order and hands each to yield,
// stopping at the first error.
func (s birthdaySource) each(ctx context.Context, yield func(store.Event) error) error {
	return s.eachPrepared(ctx, nil, yield)
}

// eachPrepared is each, calling prepare first, for every run of up to
// multistatusPageSize contacts, with the resource names of the events that
// run generates -- named from the contacts, so no event is generated before
// it is reached. A caller readies the decoration of a batch of responses
// there, and then generates, builds and charges each event in turn, so at
// most one generated event is held unbuilt at any time.
func (s birthdaySource) eachPrepared(ctx context.Context, prepare func(names []string) error, yield func(store.Event) error) error {
	for start := 0; start < len(s.contacts); start += multistatusPageSize {
		run := s.contacts[start:min(start+multistatusPageSize, len(s.contacts))]
		if prepare != nil {
			names := make([]string, 0, len(run))
			for _, contact := range run {
				if contact.Birthday != nil {
					names = append(names, birthdayEventUID(contact.AddressBookID, contact.UID))
				}
			}
			if err := prepare(names); err != nil {
				return err
			}
		}
		for i := range run {
			if err := ctx.Err(); err != nil {
				return err
			}
			event, ok := birthdayEventFor(run[i], s.year)
			if !ok {
				continue
			}
			if err := yield(event); err != nil {
				return err
			}
		}
	}
	return nil
}

// index maps the resource name of each event the collection generates to
// the contact it is generated from, without generating any.
func (s birthdaySource) index() map[string]int {
	index := make(map[string]int, len(s.contacts))
	for i, contact := range s.contacts {
		if contact.Birthday != nil {
			index[birthdayEventUID(contact.AddressBookID, contact.UID)] = i
		}
	}
	return index
}

// birthdayCalendarQuery answers a calendar-query over the generated
// collection as calendarQuery answers one over a stored collection: each
// event judged, a set past the response limit refused, and each match's
// response built and charged in turn, a bounded batch at a time.
func (h *DavServer) birthdayCalendarQuery(ctx context.Context, user *store.User, source birthdaySource, collectionPath string, report reportRequest) ([]response, error) {
	// The entries are DTSTART;VALUE=DATE, so the zone decides which instants
	// the implied day covers; the filter and the projection resolve through
	// the same one.
	projection := birthdayCalendarDataProjection(ctx, report)
	filterWork := davRequestStateFromContext(ctx).requestWork(ctx, reportWorkBudget)
	baseHref := ensureCollectionHref(collectionPath)
	matches := h.newCalendarMatches(user, report.selector, projection, func(event store.Event) string {
		return calendarObjectHref(baseHref, eventResourceName(event))
	})
	// Each event is generated, judged, and -- when it matches -- built and
	// charged before the next is generated; the decoration of a run of
	// candidates is readied first in one pass.
	err := source.eachPrepared(ctx, func(names []string) error {
		// Decoration past the byte budget leaves the answer overflowed;
		// the query still judges and counts what follows, since a match
		// count past the limit is the 403 it owes ahead of the 507.
		if err := matches.out.prepare(ctx, birthdayHrefs(baseHref, names)); err != nil && !errors.Is(err, errMultistatusTooLarge) {
			return err
		}
		return nil
	}, func(event store.Event) error {
		keep, err := calendarFilterKeeps(event, report.Filter, projection.zone, filterWork)
		if err != nil || !keep {
			return err
		}
		if err := matches.count(1); err != nil {
			return err
		}
		return putPreparedCalendarResource(ctx, matches.out, event, matches.href, projection, matches.dataSent)
	})
	if err != nil {
		return nil, err
	}
	return matches.result()
}

// birthdayHrefs names the generated events of names under baseHref.
func birthdayHrefs(baseHref string, names []string) []string {
	hrefs := make([]string, len(names))
	for i, name := range names {
		hrefs[i] = calendarObjectHref(baseHref, name)
	}
	return hrefs
}

// birthdayCalendarSync answers a DAV:sync-collection carrying no token: the
// collection and every event it generates, each charged to the byte budget
// as it is built. The collection keeps no change history to page through, so
// an answer past the response or byte limit is refused whole.
func (h *DavServer) birthdayCalendarSync(ctx context.Context, user *store.User, source birthdaySource, principalHref, cleanPath string, state birthdayCollectionState, report reportRequest) ([]response, string, error) {
	collectionHref := ensureCollectionHref(cleanPath)
	projection := birthdayCalendarDataProjection(ctx, report)
	selector := propertySelector{Prop: report.Prop}
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(user, selector, projection.requested(), nil, true))
	if err := out.add(ctx, []response{birthdayCalendarCollection(collectionHref, principalHref, state)}); err != nil {
		return nil, "", err
	}
	dataSent := calendarDataSent(selector, projection)
	href := func(event store.Event) string { return calendarObjectHref(collectionHref, eventResourceName(event)) }
	maxResponses := h.maxReportResponses()
	count := len(out.responses)
	err := source.eachPrepared(ctx, func(names []string) error {
		return out.prepare(ctx, birthdayHrefs(collectionHref, names))
	}, func(event store.Event) error {
		if count++; count > maxResponses {
			return errMultistatusTooLarge
		}
		if err := putPreparedCalendarResource(ctx, out, event, href, projection, dataSent); err != nil {
			return err
		}
		if out.overflowed {
			return errMultistatusTooLarge
		}
		return nil
	})
	if err != nil {
		return nil, "", err
	}
	return out.responses, state.syncToken(), nil
}

// birthdayCalendarSyncFromToken answers a DAV:sync-collection that carries a
// client token. The collection is generated per request and keeps no change
// history, so the only token it can answer is one naming the state it is in
// right now: there is then nothing to report. Any older token is refused under
// RFC 6578 §3.2, and the client resynchronizes against the collection whole --
// the only way a contact removed since the token was issued is reported gone.
func (h *DavServer) birthdayCalendarSyncFromToken(ctx context.Context, user *store.User, principalHref, cleanPath string, state birthdayCollectionState, report reportRequest) ([]response, string, error) {
	info, err := parseSyncToken(report.SyncToken)
	if err != nil || info.Kind != syncKindCalendar || info.ID != birthdayCalendarID {
		return nil, "", errInvalidSyncToken
	}
	syncToken := state.syncToken()
	if report.SyncToken != syncToken {
		return nil, "", errInvalidSyncToken
	}
	collectionHref := ensureCollectionHref(cleanPath)
	projection := birthdayCalendarDataProjection(ctx, report)
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(user, propertySelector{Prop: report.Prop}, projection.requested(), nil, true))
	if err := out.add(ctx, []response{birthdayCalendarCollection(collectionHref, principalHref, state)}); err != nil {
		return nil, "", err
	}
	return out.responses, syncToken, nil
}

// birthdayCalendarDataProjection is the §9.6 selection for the generated
// collection. It defines no CALDAV:calendar-timezone of its own, so §7.3 leaves
// the request's CALDAV:timezone as the only source ahead of UTC. Its
// projections draw on a pool of their own (reportProjectionWork), apart from
// the request's pool the filter judges on.
func birthdayCalendarDataProjection(ctx context.Context, report reportRequest) calendarDataProjection {
	return newCalendarDataProjection(reportCalendarData(report), reportFloatingZone(report.Timezone, nil)).withPool(reportProjectionWork(ctx))
}

// birthdayCalendarMultiGet answers a calendar-multiget over the generated
// collection. Each event an href names is generated, and its response built
// and finished, once, however many hrefs name it; every href is then charged
// to the byte budget as it is answered, so a request repeating one href
// thousands of times stops at the ceiling having built one event.
func (h *DavServer) birthdayCalendarMultiGet(ctx context.Context, user *store.User, source birthdaySource, hrefs []string, collectionPath, targetResource string, selector propertySelector, projection calendarDataProjection, request *http.Request) ([]response, error) {
	// §7.9 owes one DAV:response per href here as it does over a stored
	// collection, so an href list past the limit is refused rather than trimmed.
	if len(hrefs) > h.multigetHrefLimit() {
		return nil, errTooManyHrefs
	}
	index := source.index()
	dataSent := calendarDataSent(selector, projection)
	out := h.newReportResponseBuilder(h.newReportResponseFinisher(user, selector, projection.requested(), nil, true))
	built := make(map[string]response)
	for _, href := range hrefs {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		resolved, ok := h.resolveCalendarHrefForRequest(href, request)
		uid := resolved.ResourceName
		// The birthday collection is addressed only by its constant ID, never by
		// a slug, so no repository lookup can resolve its segment.
		id, idErr := strconv.ParseInt(resolved.Segment, 10, 64)
		// RFC 4791 §7.9: an unresolvable or out-of-scope href still owes the client a DAV:response.
		if !ok || idErr != nil || id != birthdayCalendarID || !multigetHrefInScope(targetResource, uid) {
			if err := out.putFinished(response{Href: multiGetFallbackHref(href, resolved.Path, collectionPath), Status: httpStatusNotFound}); err != nil {
				return nil, err
			}
			continue
		}
		// An in-scope href names a resource this collection spells one way, so
		// the response carries that spelling rather than the client's.
		responseHref := calendarObjectHref(collectionPath, uid)
		resp, done := built[uid]
		if !done {
			var err error
			if resp, err = h.birthdayMultigetResponse(ctx, out, source, index, uid, responseHref, projection, dataSent); err != nil {
				return nil, err
			}
			built[uid] = resp
		}
		if err := out.putFinished(resp); err != nil {
			return nil, err
		}
	}
	return out.responses, nil
}

// birthdayMultigetResponse is the finished response for the generated event
// named uid, or a 404 when the collection generates none by that name.
func (h *DavServer) birthdayMultigetResponse(ctx context.Context, out *reportResponseBuilder, source birthdaySource, index map[string]int, uid, responseHref string, projection calendarDataProjection, dataSent bool) (response, error) {
	i, found := index[uid]
	if !found {
		return response{Href: responseHref, Status: httpStatusNotFound}, nil
	}
	event, ok := birthdayEventFor(source.contacts[i], source.year)
	if !ok {
		return response{Href: responseHref, Status: httpStatusNotFound}, nil
	}
	resp, err := calendarReportResourceResponse(out, responseHref, event, projection, dataSent)
	if err != nil {
		return response{}, err
	}
	return out.finish(ctx, resp)
}

// birthdayFreeBusy returns the free-busy iCalendar text of the generated
// birthday collection. Each event is generated, judged and reduced to its
// periods one contact at a time (birthdaySource), so no more than one
// generated object is held at once. Free-busy carries no CALDAV:timezone
// element of its own, and the generated collection defines no
// CALDAV:calendar-timezone, so §7.3 leaves UTC as the only source for a
// floating value.
func (h *DavServer) birthdayFreeBusy(ctx context.Context, userID int64, tr *timeRange) (string, error) {
	contacts, err := h.listBoundedBirthdayContacts(ctx, userID)
	if err != nil {
		if errors.Is(err, errTooManyCandidateRows) {
			// §7.10 gives free-busy-query the §7.8 postcondition, which the
			// stored path answers a refused candidate read with too.
			return "", errNumberOfMatchesExceeded
		}
		return "", fmt.Errorf("failed to generate birthday events: %w", err)
	}
	work := davRequestStateFromContext(ctx).requestWork(ctx, reportWorkBudget)
	periods := newFreeBusyAccumulator(tr)
	source := birthdaySource{contacts: contacts, year: birthdayGenerationYear()}
	if err := source.each(ctx, func(event store.Event) error {
		return periods.consider(ctx, event, floatingZone{}, work)
	}); err != nil {
		return "", freeBusyReportError(err)
	}
	return periods.text(), nil
}
