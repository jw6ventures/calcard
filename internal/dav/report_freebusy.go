package dav

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// freeBusyQuery returns the free-busy iCalendar text for the calendar objects
// visible to user and intersecting the report's required time range.
//
// The collection is read in keyset pages of metadata, within the report's
// candidate-row budget. Each page is authorized for CALDAV:read-free-busy
// (RFC 4791 §6.1.1) from its metadata alone, and only the objects it grants
// are read, in batches capped at reportBodyBatchBytes (memberBodyStream). Each
// object is parsed, tested against the range and reduced to the periods it
// publishes as soon as its batch arrives; its body and parse are dropped
// before the next batch is read, so the report holds one batch of stored
// objects besides the periods it has gathered, which the period budgets
// bound. Every read runs in the request's read snapshot, so the decision and
// the bodies it admits describe the same state.
func (h *DavServer) freeBusyQuery(ctx context.Context, user *store.User, cal *store.CalendarAccess, tr *timeRange) (string, error) {
	// §7.3 gives free-busy only the collection's timezone: the report carries
	// no CALDAV:timezone element of its own.
	zone := reportFloatingZone("", cal.Timezone)
	work := davRequestStateFromContext(ctx).requestWork(ctx, reportWorkBudget)
	periods := newFreeBusyAccumulator(tr)
	kind := h.freeBusyMemberKind(user, cal)
	databaseFilter, _ := eventFilterFromTimeRange(tr)
	rowLimit := h.reportCandidateRowLimit()
	afterID := int64(0)
	scanned := 0
	for {
		events, err := h.store.Events.ListMetadataForCalendarPageAfter(ctx, cal.ID, afterID, multistatusPageSize, databaseFilter)
		if err != nil {
			return "", fmt.Errorf("failed to list events: %w", err)
		}
		if len(events) == 0 {
			break
		}
		// §7.10 gives this report the §7.8 postcondition, so a row budget the
		// generic reports answer with a capacity status is named here.
		scanned += len(events)
		if scanned > rowLimit {
			return "", errNumberOfMatchesExceeded
		}
		members, _, err := kind.readable(ctx, events)
		if err != nil {
			return "", err
		}
		stream := newMemberBodyStream(kind, members, h.reportBodyBatchBytes())
		for !stream.done() {
			batch, err := stream.read(ctx)
			if err != nil {
				return "", err
			}
			for _, outcome := range batch {
				if err := periods.consider(ctx, outcome.row, zone, work); err != nil {
					return "", freeBusyReportError(err)
				}
			}
		}
		lastID := events[len(events)-1].ID
		if lastID <= afterID || len(events) < multistatusPageSize {
			break
		}
		afterID = lastID
	}
	if work.Exhausted() {
		// A period read through a zone the request's work could not follow is
		// a guess, and this report must not publish a guessed hour as free.
		return "", errNumberOfMatchesExceeded
	}
	return periods.text(), nil
}

// freeBusyMemberKind reads the events of cal as a free-busy report sees them:
// as calendarMemberKind does, but decided on CALDAV:read-free-busy, which
// RFC 4791 §6.1.1 makes the privilege this report needs and which DAV:read
// aggregates.
func (h *DavServer) freeBusyMemberKind(user *store.User, cal *store.CalendarAccess) memberKind[store.Event] {
	kind := h.calendarMemberKind(user, cal)
	collectionPath := calendarCollectionResourcePath(cal.ID)
	kind.authorize = func(ctx context.Context, events []store.Event) ([]memberAccess, error) {
		entries, err := h.prefetchCalendarACLEntries(ctx, user, cal.ID, events)
		if err != nil {
			return nil, err
		}
		decider := newBatchedObjectACLDecider(user, cal.UserID, collectionPath, entries)
		return decideMembers(events, eventResourceName, func(name string) memberAccess {
			return calendarPrivilegeDecisionWithDecider(cal, name, "read-free-busy", decider)
		}), nil
	}
	return kind
}

// freeBusyReportError answers a range this report will not compute in full
// with the DAV:number-of-matches-within-limits postcondition, the one failure
// RFC 4791 §7.10 gives the report (by reference to §7.8), rather than letting an
// internal budget surface as a server fault. The cause stays wrapped so the log
// records which limit was reached.
//
// Three limits reach here, and they mean different things:
//   - the expansion output budget and the stored-period cap are spent on the
//     busy time the request's range holds; a narrower range can succeed, which
//     is the statement about the request §7.8 describes.
//   - ErrRecurrenceScanLimit says one stored rule needs more generation work
//     over the range than the server undertakes, a property of the resource.
//     It is still this postcondition: the server cannot return the complete
//     result within its limits, and nothing else §7.10 offers is truthful.
//     Leaving the resource out would publish its busy time as free, and padding
//     the range with invented busy time would hide the failure as an answer.
func freeBusyReportError(err error) error {
	if errors.Is(err, ical.ErrRecurrenceExpansionLimit) || errors.Is(err, errFreeBusyStoredPeriodLimit) {
		return fmt.Errorf("%w: %w", errNumberOfMatchesExceeded, err)
	}
	return err
}

// freeBusyCandidate is one calendar object under consideration, parsed once so
// its time-range test and period derivation read the same component tree.
type freeBusyCandidate struct {
	event   store.Event
	matcher calendarTimeRangeMatcher
}

// freeBusyAccumulator gathers the busy periods of a free-busy report one
// calendar object at a time, spending the report's period budgets as it goes,
// so no object need be held once its periods are taken. Every candidate's
// periods are kept until text merges them: §7.10's coalescing is a
// collection-wide question.
type freeBusyAccumulator struct {
	tr                   *timeRange
	rangeStart, rangeEnd time.Time
	budget               *freeBusyBudget
	intervals            []freeBusyInterval
}

func newFreeBusyAccumulator(tr *timeRange) *freeBusyAccumulator {
	rangeStart, rangeEnd, _ := calendarTimeRangeBounds(tr)
	return &freeBusyAccumulator{tr: tr, rangeStart: rangeStart, rangeEnd: rangeEnd, budget: newFreeBusyBudget()}
}

// consider parses one stored or generated object and, when it intersects the
// report's range, adds the periods it publishes over that range. An object
// holding no VCALENDAR publishes nothing. Expanding a recurring object can take
// milliseconds, so the request is checked before each one for the reason
// applyCalendarFilter does.
func (p *freeBusyAccumulator) consider(ctx context.Context, event store.Event, zone floatingZone, work *ical.RequestWork) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	matcher, parsed := newEventTimeRangeMatcher(event, zone, work)
	if !parsed {
		return nil
	}
	if p.tr != nil {
		inRange := matcherInTimeRange(matcher, p.tr)
		if *matcher.expansionError != nil {
			return *matcher.expansionError
		}
		if !inRange {
			return nil
		}
	}
	published, err := freeBusyIntervals(freeBusyCandidate{event: event, matcher: matcher}, p.rangeStart, p.rangeEnd, p.budget)
	if err != nil {
		return err
	}
	p.intervals = append(p.intervals, published...)
	return nil
}

// freeBusyHasTimeRange reports whether the range the §9.11 grammar required
// carries usable bounds. Without them the report degenerates into a
// full-collection read and an unbounded text/calendar response.
//
// The end has to be one the request spelled, which is more than §9.9 asks of a
// time-range in general. §7.10 answers with the periods the range covers rather
// than with which resources reach it, and an open end covers endlessly many: the
// report has no answer to give, so it is refused instead of attempted. An open
// start is left alone, since no period precedes the earliest DTSTART stored.
func freeBusyHasTimeRange(tr *timeRange) bool {
	_, end, ok := calendarTimeRangeBounds(tr)
	return ok && !openTimeRangeEnd(end)
}

// text is the §7.10 response body publishing the periods gathered so far.
func (p *freeBusyAccumulator) text() string {
	var sb strings.Builder
	sb.WriteString("BEGIN:VCALENDAR\r\n")
	sb.WriteString("VERSION:2.0\r\n")
	sb.WriteString("PRODID:" + calDAVServerProdID + "\r\n")
	sb.WriteString("BEGIN:VFREEBUSY\r\n")
	now := time.Now().UTC()
	// RFC 5545 §3.6.4 makes UID as REQUIRED in a VFREEBUSY as DTSTAMP is, so a
	// response omitting it is not a valid iCalendar object. The report builds a
	// fresh component per request rather than identifying a stored resource, so
	// the value only has to be unique.
	sb.WriteString(fmt.Sprintf("UID:%s-%s@calcard\r\n", now.Format("20060102T150405Z"), freeBusyUIDSuffix()))
	sb.WriteString(fmt.Sprintf("DTSTAMP:%s\r\n", now.Format("20060102T150405Z")))

	if tr := p.tr; tr != nil {
		if tr.Start != "" {
			sb.WriteString(fmt.Sprintf("DTSTART:%s\r\n", tr.Start))
		}
		if tr.End != "" {
			sb.WriteString(fmt.Sprintf("DTEND:%s\r\n", tr.End))
		}
	}

	// §9.11 requires exactly one CALDAV:time-range, and a report whose bounds
	// are unusable is refused before dispatch, so every period was selected
	// against a real range. §7.10 asks for duplicates to be dropped and
	// consecutive or overlapping periods of the same type to be coalesced.
	// Both are collection-wide questions, so the merge runs once over every
	// candidate rather than per resource: two calendar objects can perfectly
	// well cover the same hour.
	for _, interval := range mergeFreeBusyPeriods(p.intervals) {
		sb.WriteString(fmt.Sprintf("FREEBUSY%s:%s/%s\r\n",
			freeBusyTypeParameter(interval.fbType),
			interval.start.UTC().Format("20060102T150405Z"),
			interval.end.UTC().Format("20060102T150405Z")))
	}
	p.intervals = nil

	sb.WriteString("END:VFREEBUSY\r\n")
	sb.WriteString("END:VCALENDAR\r\n")
	return sb.String()
}

var freeBusyUIDFallbackSequence atomic.Uint64

func freeBusyUIDSuffix() string {
	return freeBusyUIDSuffixFrom(rand.Reader, time.Now().UTC())
}

func freeBusyUIDSuffixFrom(reader io.Reader, now time.Time) string {
	b := make([]byte, 8)
	if _, err := io.ReadFull(reader, b); err == nil {
		return hex.EncodeToString(b)
	}
	return fmt.Sprintf("fallback-%x-%x", now.UnixNano(), freeBusyUIDFallbackSequence.Add(1))
}
