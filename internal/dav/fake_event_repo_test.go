package dav

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/store"
)

type fakeEventRepo struct {
	// ignoreFilter drops the time-range narrowing the PostgreSQL predicates
	// apply, so a test can compare the pushdown path against a full scan.
	ignoreFilter             bool
	events                   map[string]*store.Event
	deleted                  []string
	copyErr                  error
	moveErr                  error
	upsertErr                error
	getByUIDErr              error
	getByUIDErrKey           string
	getByResourceNameErr     error
	getByResourceNameKey     string
	resourceLookupSequence   []*store.Event
	uidLookupSequence        []*store.Event
	resourceLookupCount      int
	upsertCalls              int
	batchResourceLookupCount int
	listForCalendarCalls     int
	// pageLookupCount counts the keyset page reads, with bodies or without.
	pageLookupCount int
	// listPageErr fails every ListForCalendarPageAfter and
	// ListMetadataForCalendarPageAfter call when set.
	listPageErr error
	// bodyPageLookupCount counts the ListForCalendarPageAfter calls, whose
	// page carries every event's body; pageLookupCount counts them beside
	// the ListMetadataForCalendarPageAfter calls.
	bodyPageLookupCount int
	// metadataLookupCount counts the reads that return events without their
	// bodies: ListMetadataForCalendarPageAfter, ListMetadataByResourceNames
	// and ListChangesAfter.
	metadataLookupCount int
	// bodyBatchBytes records, per ReadBoundBodies call, the octets of the
	// bodies it returned; batchResourceLookupCount counts the calls.
	bodyBatchBytes []int
	// beforeBodyRead, when set, runs at the start of every ReadBoundBodies
	// call: a test changes the calendar there, between a report's metadata
	// read and its body read.
	beforeBodyRead func()
	// acl, when set, is the ACL repository a body read binds each ref's ACL
	// fingerprint against, as the store binds it to acl_entries.
	acl *fakeACLRepo
	// listByResourceNamesErr fails every ListMetadataByResourceNames and
	// ReadBoundBodies call when set.
	listByResourceNamesErr   error
	overwriteMoveDeletedRepo *fakeDeletedResourceRepo
	// tombstones holds the removals ListChangesAfter merges into the change
	// stream, as the store reads deleted_resources beside the member rows.
	tombstones *fakeDeletedResourceRepo
	// listChangesErr fails every ListChangesAfter call when set.
	listChangesErr error
}

func (f *fakeEventRepo) key(calendarID int64, uid string) string {
	return fmt.Sprintf("%d:%s", calendarID, uid)
}

func (f *fakeEventRepo) Upsert(ctx context.Context, event store.Event) (*store.Event, error) {
	f.upsertCalls++
	if f.upsertErr != nil {
		return nil, f.upsertErr
	}
	if f.events == nil {
		f.events = map[string]*store.Event{}
	}
	if event.ResourceName == "" {
		event.ResourceName = event.UID
	}
	copy := event
	f.events[f.key(event.CalendarID, event.UID)] = &copy
	return &copy, nil
}

func (f *fakeEventRepo) DeleteByUID(ctx context.Context, calendarID int64, uid string) error {
	f.deleted = append(f.deleted, f.key(calendarID, uid))
	delete(f.events, f.key(calendarID, uid))
	return nil
}

func (f *fakeEventRepo) GetByUID(ctx context.Context, calendarID int64, uid string) (*store.Event, error) {
	if event, ok := nextScriptedLookup(&f.uidLookupSequence); ok {
		return event, nil
	}
	if err := scriptedLookupErr(f.getByUIDErr, f.getByUIDErrKey, f.key(calendarID, uid)); err != nil {
		return nil, err
	}
	if ev, ok := f.events[f.key(calendarID, uid)]; ok {
		copy := *ev
		return &copy, nil
	}
	return nil, nil
}

func (f *fakeEventRepo) GetByResourceName(ctx context.Context, calendarID int64, resourceName string) (*store.Event, error) {
	f.resourceLookupCount++
	if event, ok := nextScriptedLookup(&f.resourceLookupSequence); ok {
		return event, nil
	}
	if err := scriptedLookupErr(f.getByResourceNameErr, f.getByResourceNameKey, f.key(calendarID, resourceName)); err != nil {
		return nil, err
	}
	return fakeEventFields.byName(f.events, calendarID, resourceName), nil
}

func (f *fakeEventRepo) ReadBoundBodies(ctx context.Context, calendarID int64, collectionACLPath string, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[store.Event], error) {
	f.batchResourceLookupCount++
	if f.beforeBodyRead != nil {
		f.beforeBodyRead()
	}
	if f.listByResourceNamesErr != nil {
		return store.MemberBodies[store.Event]{}, f.listByResourceNamesErr
	}
	bodies, size := fakeEventFields.boundBodies(f.events, calendarID, collectionACLPath, refs, maxBytes, f.acl)
	f.bodyBatchBytes = append(f.bodyBatchBytes, size)
	return bodies, nil
}

func (f *fakeEventRepo) ListMetadataByResourceNames(ctx context.Context, calendarID int64, resourceNames []string) ([]store.Event, error) {
	f.metadataLookupCount++
	if f.listByResourceNamesErr != nil {
		return nil, f.listByResourceNamesErr
	}
	return fakeEventMetadata(fakeEventFields.byNames(f.events, calendarID, resourceNames)), nil
}

// fakeEventMetadata reads events as the store's metadata reads return them:
// no body or derived columns, and the body's size in BodySize.
func fakeEventMetadata(events []store.Event) []store.Event {
	for i := range events {
		events[i].BodySize = len(events[i].RawICAL)
		events[i].RawICAL = ""
		events[i].Summary, events[i].Description, events[i].Location = nil, nil, nil
		events[i].DTStart, events[i].DTEnd = nil, nil
	}
	return events
}

func (f *fakeEventRepo) ListForCalendar(ctx context.Context, calendarID int64) ([]store.Event, error) {
	f.listForCalendarCalls++
	return fakeEventFields.inCollection(f.events, calendarID), nil
}

func (f *fakeEventRepo) ListForCalendarPageAfter(ctx context.Context, calendarID, afterID int64, limit int, filter store.EventFilter) ([]store.Event, error) {
	f.bodyPageLookupCount++
	return f.pageAfter(calendarID, afterID, limit, filter)
}

func (f *fakeEventRepo) ListMetadataForCalendarPageAfter(ctx context.Context, calendarID, afterID int64, limit int, filter store.EventFilter) ([]store.Event, error) {
	f.metadataLookupCount++
	events, err := f.pageAfter(calendarID, afterID, limit, filter)
	return fakeEventMetadata(events), err
}

func (f *fakeEventRepo) pageAfter(calendarID, afterID int64, limit int, filter store.EventFilter) ([]store.Event, error) {
	f.pageLookupCount++
	if f.listPageErr != nil {
		return nil, f.listPageErr
	}
	var result []store.Event
	for _, event := range f.events {
		if f.onPageAfter(*event, calendarID, afterID, filter) {
			result = append(result, *event)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return truncateToLimit(result, limit), nil
}

func (f *fakeEventRepo) onPageAfter(event store.Event, calendarID, afterID int64, filter store.EventFilter) bool {
	return event.CalendarID == calendarID && pageCursorAdmits(afterID, event.ID) && f.keeps(event, filter)
}

// pageCursorAdmits reports whether a row follows the paging cursor afterID. The
// zero cursor also admits rows whose fixtures left the id unset.
func pageCursorAdmits(afterID, id int64) bool {
	return id > afterID || afterID == 0 && id == 0
}

func (f *fakeEventRepo) ListForCalendarFiltered(ctx context.Context, calendarID int64, filter store.EventFilter) ([]store.Event, error) {
	f.listForCalendarCalls++
	var result []store.Event
	for _, event := range f.events {
		if event.CalendarID == calendarID && f.keeps(*event, filter) {
			result = append(result, *event)
		}
	}
	return result, nil
}

func (f *fakeEventRepo) keeps(event store.Event, filter store.EventFilter) bool {
	return f.ignoreFilter || eventFilterKeeps(event, filter)
}

// eventFilterKeeps mirrors the time-range narrowing the PostgreSQL predicates
// apply, so a report exercised against this fake sees the same candidate set a
// real query plan would hand it. The infinity fallbacks are the COALESCE tails:
// a row with no derived bound at all stays a candidate for every range and the
// in-memory RFC 4791 §9.9 test decides it.
//
// Every column the predicates read is derived from the payload here rather than
// taken off store.Event, because that is where they come from in production: a
// fixture whose fields disagree with its own iCalendar would otherwise be
// narrowed on bounds no stored row could ever have.
func eventFilterKeeps(event store.Event, filter store.EventFilter) bool {
	dtstart, dtend := fakeEventColumns(event.RawICAL)
	recurrenceStart, recurrenceUntil := fakeRecurrenceBounds(event.RawICAL)
	endsBeforeRange := timeBefore(firstNonNilTime(recurrenceUntil, dtend), filter.Start)
	startsAfterRange := timeBefore(filter.End, firstNonNilTime(recurrenceStart, dtstart))
	return !endsBeforeRange && !startsAfterRange
}

// timeBefore reports whether a precedes b, and is false when either is unknown.
func timeBefore(a, b *time.Time) bool {
	return a != nil && b != nil && a.Before(*b)
}

// fakeEventColumns derives the dtstart and dtend columns the way
// store.parseICalFields does: from the primary VEVENT alone, and dtend only from
// a literal DTEND property. No other component type populates either.
func fakeEventColumns(raw string) (*time.Time, *time.Time) {
	component := ical.PrimaryVEventComponent(raw)
	if component == nil {
		return nil, nil
	}
	read := func(name string) *time.Time {
		property, ok := ical.ComponentProperty(component, name)
		if !ok {
			return nil
		}
		parsed, ok := ical.ParsePropertyDateTimeLocal(property.KeyPart, property.Value)
		if !ok {
			return nil
		}
		return &parsed
	}
	return read("DTSTART"), read("DTEND")
}

func fakeRecurrenceBounds(raw string) (*time.Time, *time.Time) {
	bounds := ical.ConservativeRecurrenceBounds(raw)
	if !bounds.Recurring {
		return nil, nil
	}
	start, until := bounds.Start, bounds.Until
	if bounds.StartUnknown {
		sentinel := ical.RecurrenceStartSentinel
		start = &sentinel
	}
	if bounds.UntilUnknown {
		sentinel := ical.RecurrenceUntilSentinel
		until = &sentinel
	}
	return start, until
}

func firstNonNilTime(candidates ...*time.Time) *time.Time {
	for _, candidate := range candidates {
		if candidate != nil {
			return candidate
		}
	}
	return nil
}

func (f *fakeEventRepo) ListForCalendarPaginated(ctx context.Context, calendarID int64, limit, offset int) (*store.PaginatedResult[store.Event], error) {
	events, _ := f.ListForCalendar(ctx, calendarID)
	return &store.PaginatedResult[store.Event]{
		Items:      events,
		TotalCount: len(events),
		Limit:      limit,
		Offset:     offset,
	}, nil
}

func (f *fakeEventRepo) ListByUIDs(ctx context.Context, calendarID int64, uids []string) ([]store.Event, error) {
	return nil, nil
}

func (f *fakeEventRepo) ListChangesAfter(ctx context.Context, calendarID int64, after store.SyncCursor, removals bool, limit int) (store.SyncChanges[store.Event], error) {
	f.metadataLookupCount++
	if f.listChangesErr != nil {
		return store.SyncChanges[store.Event]{}, f.listChangesErr
	}
	members := fakeEventMetadata(fakeEventFields.inCollection(f.events, calendarID))
	var tombstones []store.DeletedResource
	if removals {
		tombstones = f.tombstones.collectionTombstones("event", calendarID)
	}
	return fakeEventFields.changesAfter(members, tombstones, after, limit), nil
}

func (f *fakeEventRepo) ListRecentByUser(ctx context.Context, userID int64, limit int) ([]store.Event, error) {
	return nil, nil
}

func (f *fakeEventRepo) MaxLastModified(ctx context.Context, calendarID int64) (time.Time, error) {
	var max time.Time
	for _, ev := range f.events {
		if ev.CalendarID != calendarID {
			continue
		}
		if ev.LastModified.After(max) {
			max = ev.LastModified
		}
	}
	return max, nil
}

func (f *fakeEventRepo) MoveToCalendar(ctx context.Context, fromCalendarID, toCalendarID int64, uid, destResourceName string) error {
	if f.moveErr != nil {
		return f.moveErr
	}
	oldKey := f.key(fromCalendarID, uid)
	ev, ok := f.events[oldKey]
	if !ok {
		return nil
	}
	if destResourceName != "" {
		f.evictForMove(toCalendarID, uid, destResourceName)
	}
	delete(f.events, oldKey)
	ev.CalendarID = toCalendarID
	if destResourceName != "" {
		ev.ResourceName = destResourceName
	}
	f.events[f.key(toCalendarID, uid)] = ev
	return nil
}

// evictForMove removes the members of a calendar a MOVE overwrites, recording
// the tombstone the store writes for each.
func (f *fakeEventRepo) evictForMove(calendarID int64, movedUID, name string) {
	for _, existing := range fakeEventFields.evict(f.events, calendarID, movedUID, name) {
		f.overwriteMoveDeletedRepo.recordRemoval(store.DeletedResource{
			ResourceType: "event",
			CollectionID: calendarID,
			UID:          existing.UID,
			ResourceName: eventResourceName(existing),
			DeletedAt:    time.Now(),
		})
	}
}

func (f *fakeEventRepo) TransferCalendarObject(ctx context.Context, transfer store.CalendarObjectTransfer) (*store.CalendarObjectTransferResult, error) {
	if err := f.transferErr(transfer.Operation); err != nil {
		return nil, err
	}
	source, err := f.unchangedTransferSource(ctx, transfer)
	if err != nil {
		return nil, err
	}
	destination, err := f.unchangedTransferDestination(ctx, transfer)
	if err != nil {
		return nil, err
	}
	if destination != nil && !transfer.Overwrite {
		return nil, store.ErrPreconditionFailed
	}
	if conflict, err := f.transferUIDConflict(ctx, transfer, source); err != nil {
		return conflict, err
	}
	return f.storeTransferred(transfer, source, destination), nil
}

func (f *fakeEventRepo) transferErr(operation store.CalendarObjectTransferOperation) error {
	switch operation {
	case store.CalendarObjectCopy:
		return f.copyErr
	case store.CalendarObjectMove:
		return f.moveErr
	}
	return nil
}

// unchangedTransferSource reads the source the transfer names, failing with
// store.ErrResourceStateChanged unless it is still the object the request read.
func (f *fakeEventRepo) unchangedTransferSource(ctx context.Context, transfer store.CalendarObjectTransfer) (*store.Event, error) {
	source, err := f.GetByResourceName(ctx, transfer.SourceCalendarID, transfer.SourceResourceName)
	if err != nil {
		return nil, err
	}
	if source == nil || source.UID != transfer.SourceUID || source.ETag != transfer.ExpectedSourceETag || source.RawICAL != transfer.RawICAL {
		return nil, store.ErrResourceStateChanged
	}
	return source, nil
}

// unchangedTransferDestination reads the destination the transfer names,
// failing with store.ErrResourceStateChanged unless it is in the state the
// request authorized against.
func (f *fakeEventRepo) unchangedTransferDestination(ctx context.Context, transfer store.CalendarObjectTransfer) (*store.Event, error) {
	destination, err := f.GetByResourceName(ctx, transfer.DestinationCalendarID, transfer.DestinationResourceName)
	if err != nil {
		return nil, err
	}
	if !transferStateMatches(transfer.ExpectedDestination, destination) {
		return nil, store.ErrResourceStateChanged
	}
	return destination, nil
}

func transferStateMatches(expected store.CalendarObjectTransferState, found *store.Event) bool {
	if found == nil {
		return !expected.Exists
	}
	return expected.Exists && found.UID == expected.UID && found.ETag == expected.ETag
}

// transferUIDConflict refuses a transfer that would leave two objects of the
// destination calendar with the source's UID.
func (f *fakeEventRepo) transferUIDConflict(ctx context.Context, transfer store.CalendarObjectTransfer, source *store.Event) (*store.CalendarObjectTransferResult, error) {
	byUID, err := f.GetByUID(ctx, transfer.DestinationCalendarID, source.UID)
	if err != nil {
		return nil, err
	}
	if byUID != nil && !transferReplaces(*byUID, *source, transfer.DestinationResourceName) {
		return &store.CalendarObjectTransferResult{Conflict: byUID}, store.ErrUIDConflict
	}
	if transfer.Operation == store.CalendarObjectCopy && transfer.SourceCalendarID == transfer.DestinationCalendarID {
		return &store.CalendarObjectTransferResult{Conflict: source}, store.ErrUIDConflict
	}
	return nil, nil
}

// transferReplaces reports whether holder, an object already carrying the
// source's UID in the destination calendar, is one the transfer itself
// replaces: the source, or the object at the destination name.
func transferReplaces(holder, source store.Event, destinationName string) bool {
	holderName := eventResourceName(holder)
	isSource := holder.CalendarID == source.CalendarID && holderName == eventResourceName(source)
	return isSource || holderName == destinationName
}

func (f *fakeEventRepo) storeTransferred(transfer store.CalendarObjectTransfer, source, destination *store.Event) *store.CalendarObjectTransferResult {
	if destination != nil {
		delete(f.events, f.key(destination.CalendarID, destination.UID))
	}
	copy := *source
	copy.CalendarID = transfer.DestinationCalendarID
	copy.ResourceName = transfer.DestinationResourceName
	if transfer.Operation == store.CalendarObjectCopy {
		copy.ETag = transfer.ETag
	}
	if transfer.Operation == store.CalendarObjectMove {
		delete(f.events, f.key(source.CalendarID, source.UID))
	}
	if f.events == nil {
		f.events = make(map[string]*store.Event)
	}
	f.events[f.key(copy.CalendarID, copy.UID)] = &copy
	return &store.CalendarObjectTransferResult{Event: &copy, Created: destination == nil}
}

type errorEventRepo struct{}

func (e *errorEventRepo) Upsert(ctx context.Context, event store.Event) (*store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) DeleteByUID(ctx context.Context, calendarID int64, uid string) error {
	return errors.New("fail")
}

func (e *errorEventRepo) GetByUID(ctx context.Context, calendarID int64, uid string) (*store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) GetByResourceName(ctx context.Context, calendarID int64, resourceName string) (*store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) ReadBoundBodies(context.Context, int64, string, []store.MemberBodyRef, int) (store.MemberBodies[store.Event], error) {
	return store.MemberBodies[store.Event]{}, errors.New("fail")
}

func (e *errorEventRepo) ListMetadataByResourceNames(ctx context.Context, calendarID int64, resourceNames []string) ([]store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) ListForCalendar(ctx context.Context, calendarID int64) ([]store.Event, error) {
	return nil, errors.New("fail")
}
func (e *errorEventRepo) ListForCalendarPageAfter(context.Context, int64, int64, int, store.EventFilter) ([]store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) ListMetadataForCalendarPageAfter(context.Context, int64, int64, int, store.EventFilter) ([]store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) ListForCalendarFiltered(ctx context.Context, calendarID int64, _ store.EventFilter) ([]store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) ListForCalendarPaginated(ctx context.Context, calendarID int64, limit, offset int) (*store.PaginatedResult[store.Event], error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) ListByUIDs(ctx context.Context, calendarID int64, uids []string) ([]store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) ListChangesAfter(ctx context.Context, calendarID int64, after store.SyncCursor, removals bool, limit int) (store.SyncChanges[store.Event], error) {
	return store.SyncChanges[store.Event]{}, errors.New("fail")
}

func (e *errorEventRepo) ListRecentByUser(ctx context.Context, userID int64, limit int) ([]store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) MaxLastModified(ctx context.Context, calendarID int64) (time.Time, error) {
	return time.Time{}, errors.New("fail")
}

func (e *errorEventRepo) MoveToCalendar(ctx context.Context, fromCalendarID, toCalendarID int64, uid, destResourceName string) error {
	return errors.New("fail")
}
