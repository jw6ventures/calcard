package dav

import (
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/calobject"
	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

// validatedCalendarObject is a calendar object resource the validator accepted.
// Body is the octets to store: a transferred object's as they are stored, and a
// submitted object's as ical.TrimLeading leaves them, completed as
// completeCalendarObject describes, and with each fold inside a character
// moved as refoldedAtCharacters describes.
type validatedCalendarObject struct {
	Body     string
	UID      string
	Analysis calendarAnalysis
}

// validateCalendarObjectForStorage is the validator every write of submitted
// calendar data goes through: DAV PUT, and the REST API and the UI's event
// editor and import through ValidateCalendarObject. COPY and MOVE, which write
// an object the store already holds, go through
// validateTransferredCalendarObject.
//
// The store keeps the body it returns: the submitted octets less a leading
// byte order mark, white space and line breaks (ical.TrimLeading), completed as
// completeCalendarObject describes. A DATE
// DTEND on its DTSTART's date is written as the next day, and a TZID
// parameter on a date property is trimmed of white space. While the object
// stays within the resource size limit, a TZID naming UTC is rewritten as the
// UTC value, VERSION, PRODID and DTSTAMP are added where missing, and the
// host's definition of each zone the object names without defining is added,
// replacing any definition of that zone the server wrote before. A fold that
// splits a character is moved to the boundary before it. The ETag names the
// stored octets, and a PUT response withholds it when they differ from the
// submitted ones.
func validateCalendarObjectForStorage(raw string, cal *store.CalendarAccess) (*validatedCalendarObject, *calendarObjectFault) {
	return validateCalendarObjectReadAs(raw, cal, readSubmitted, nil)
}

// validateTransferredCalendarObject is validateCalendarObjectForStorage for an
// object the store holds that COPY or MOVE writes again. Its lines are read as
// readTransferred describes: objects stored without parameter checks may hold
// malformed ones, which every reader leaves out, so moving one changes nothing
// any reading of it says. Its octets are kept as they are stored, a leading
// byte order mark included: it was accepted as it is, and changing them would
// change the ETag of every member a collection MOVE carries. Nor is its UID
// held to store.MaxIdentifierOctets: the store already holds it, and a longer
// UID a 1.1.x release stored must still be copyable and movable.
//
// pool is the budget the object's recurrence and observance work draws on
// when it is one of many validated for one request, as a collection transfer's
// members are; nil gives the object a pool of its own.
func validateTransferredCalendarObject(raw string, cal *store.CalendarAccess, pool *ical.RequestWork) (*validatedCalendarObject, *calendarObjectFault) {
	return validateCalendarObjectReadAs(raw, cal, readTransferred, pool)
}

// validateCalendarObjectReadAs validates raw as reading reads it. Both of its
// readings of the object, the parsed tree's and the ObjectTimes' that the
// analysis and the recurrence check go through, draw on pool, so what one
// object may cost is bounded as a whole and not once per reading.
//
// A reading that pool ran out on while it followed a zone the object defines
// read that zone as UTC, so what either reading answered may be wrong, the
// metadata it produced included. An object whose pool ran out with either
// reading starved is therefore refused with max-instances, as one whose
// recurrence exceeds the work a validation may spend is, whatever else the
// validation found. A reading that stopped at its own limit with the pool
// still funded is not: it stops there on any pool, so its answer does not
// depend on this one.
func validateCalendarObjectReadAs(raw string, cal *store.CalendarAccess, reading icalReading, pool *ical.RequestWork) (*validatedCalendarObject, *calendarObjectFault) {
	if int64(len(raw)) > maxDAVBodyBytes {
		return nil, forbiddenFault(conditionMaxResourceSize)
	}
	stored := raw
	// Dropped here, and not only by UnfoldLines, so the edits a submitted
	// object is stored with find its lines where they are in raw.
	raw = ical.TrimLeading(raw)

	if pool == nil {
		pool = ical.NewRequestWork(nil, ical.ObjectWorkBudget)
	}
	lines := ical.UnfoldLines(raw)
	if !storableContentLines(lines) {
		return nil, invalidCalendarData()
	}
	root, err := parseICalendarTree(lines, reading)
	if err != nil {
		return nil, invalidCalendarData()
	}
	root.drawOn(pool)
	// A submitted object is read as it will be stored, so the metadata the
	// store indexes is what reading the stored body gives.
	readLines := lines
	if reading == readSubmitted {
		readLines = withoutDateTZIDs(lines)
	}
	times := ical.NewObjectTimes(readLines, sharedTimezoneOnsets, pool)
	validated, fault := validateReadCalendarObject(calendarBody{raw: raw, stored: stored, lines: lines, readLines: readLines}, root, times, cal, reading)
	if pool.Exhausted() && (times.Starved() || root.submittedZones().work.Starved()) {
		return nil, forbiddenFault(conditionMaxInstances)
	}
	return validated, fault
}

// calendarBody is a calendar object's octets as validation reads them: raw
// as ical.TrimLeading leaves it, stored as the store holds it, lines raw's
// unfolded content lines, and readLines those lines as the stored body will
// read.
type calendarBody struct {
	raw, stored      string
	lines, readLines []string
}

// validateReadCalendarObject is the validation of a parsed calendar object
// body through the tree root and the dates times resolves, which was made
// from body.readLines. It does not know whether either reading was starved of the
// pool; validateCalendarObjectReadAs does.
func validateReadCalendarObject(body calendarBody, root *icalNode, times *ical.ObjectTimes, cal *store.CalendarAccess, reading icalReading) (*validatedCalendarObject, *calendarObjectFault) {
	if fault := validateCalendarObject(root); fault != nil {
		return nil, fault
	}
	if reading == readSubmitted {
		if fault := validateSubmittedCalendarProperties(root); fault != nil {
			return nil, fault
		}
	}
	analysis, err := analyzeUnfoldedICalendar(body.raw, body.readLines, times)
	if err != nil {
		return nil, invalidCalendarData()
	}
	if !calendarAcceptsComponents(cal, analysis.Components) {
		return nil, forbiddenFault(conditionSupportedCalendarComponent)
	}
	if analysis.MaxAttendees > ical.MaxAttendeesPerInstance {
		return nil, forbiddenFault(conditionMaxAttendeesPerInstance)
	}
	exceedsInstances, validRecurrence := ical.RecurrenceSetExceedsLimitOf(times, ical.MaxRecurrenceInstances)
	if !validRecurrence {
		return nil, invalidCalendarData()
	}
	if exceedsInstances {
		return nil, forbiddenFault(conditionMaxInstances)
	}
	uid, err := analysis.uid()
	if err != nil {
		return nil, invalidCalendarObjectResource()
	}
	if reading == readTransferred {
		return &validatedCalendarObject{Body: body.stored, UID: uid, Analysis: analysis}, nil
	}
	if len(uid) > store.MaxIdentifierOctets {
		// The UID is a unique index key, whose entries PostgreSQL bounds in
		// size.
		return nil, invalidCalendarObjectResource().withCause(calobject.ErrUIDTooLong)
	}
	// The completion changes nothing the analysis above read -- a DATE DTEND
	// on its DTSTART is read as the day after, and the definitions speak for
	// the host's zones, through which it already read every TZID they define --
	// so the object is completed only once it is accepted.
	_, maxDate := ical.DateLimits()
	countedEnd := maxDate
	if until := analysis.Metadata.RecurrenceUntil; until != nil && until.Before(maxDate) {
		countedEnd = *until
	}
	completed := completeCalendarObject(body.raw, body.lines, root, countedEnd, time.Now(), ical.VTimezone, maxDAVBodyBytes)
	return &validatedCalendarObject{Body: refoldedAtCharacters(completed), UID: uid, Analysis: analysis}, nil
}

// storableContentLines reports whether lines, the unfolded content lines of
// an iCalendar or vCard body, are text the store can hold: UTF-8, which RFC
// 5545 §3.1.4 and RFC 6350 §3.1 make the only charset of either, with no NUL,
// which PostgreSQL TEXT cannot hold. The lines are read unfolded because a
// fold may fall between the octets of one character.
func storableContentLines(lines []string) bool {
	for _, line := range lines {
		if !utf8.ValidString(line) || strings.IndexByte(line, 0) >= 0 {
			return false
		}
	}
	return true
}

var _ calobject.Validator = ValidateCalendarObject

// ValidateCalendarObject is the calobject.Validator the REST API and the UI
// write calendar data through: it applies to raw the validation a DAV PUT of it
// into cal would, the bound on the UID's length included. Unlike a PUT, it
// first writes the durations and date lists a stored object may carry outside
// the grammar within it (canonicalLegacyLines): the UI's editor and REST
// clients write back the lines of an object they did not change, and such an
// object must stay editable. A nil cal stands for a collection with the
// server's default supported components. A refusal is a *calobject.Error.
func ValidateCalendarObject(raw string, cal *store.CalendarAccess) (*calobject.Object, error) {
	validated, fault := validateCalendarObjectForStorage(canonicalLegacyLines(raw), cal)
	if fault != nil {
		return nil, calobject.NewError(fault.status, fault.conditions, fault.cause)
	}
	return &calobject.Object{Body: validated.Body, UID: validated.UID, Metadata: validated.Analysis.Metadata}, nil
}
