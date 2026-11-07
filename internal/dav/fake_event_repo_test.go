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
	pageLookupCount          int
	// listPageErr fails every ListForCalendarPageAfter call when set.
	listPageErr error
	// listByResourceNamesErr fails every ListByResourceNames call when set.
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
	if len(f.uidLookupSequence) > 0 {
		event := f.uidLookupSequence[0]
		f.uidLookupSequence = f.uidLookupSequence[1:]
		if event == nil {
			return nil, nil
		}
		copy := *event
		return &copy, nil
	}
	if f.getByUIDErr != nil && (f.getByUIDErrKey == "" || f.getByUIDErrKey == f.key(calendarID, uid)) {
		return nil, f.getByUIDErr
	}
	if ev, ok := f.events[f.key(calendarID, uid)]; ok {
		copy := *ev
		return &copy, nil
	}
	return nil, nil
}

func (f *fakeEventRepo) GetByResourceName(ctx context.Context, calendarID int64, resourceName string) (*store.Event, error) {
	f.resourceLookupCount++
	if len(f.resourceLookupSequence) > 0 {
		event := f.resourceLookupSequence[0]
		f.resourceLookupSequence = f.resourceLookupSequence[1:]
		if event == nil {
			return nil, nil
		}
		copy := *event
		return &copy, nil
	}
	if f.getByResourceNameErr != nil && (f.getByResourceNameKey == "" || f.getByResourceNameKey == f.key(calendarID, resourceName)) {
		return nil, f.getByResourceNameErr
	}
	for _, ev := range f.events {
		if ev.CalendarID != calendarID {
			continue
		}
		name := ev.ResourceName
		if name == "" {
			name = ev.UID
		}
		if name == resourceName {
			copy := *ev
			return &copy, nil
		}
	}
	return nil, nil
}

func (f *fakeEventRepo) ListByResourceNames(ctx context.Context, calendarID int64, resourceNames []string) ([]store.Event, error) {
	f.batchResourceLookupCount++
	if f.listByResourceNamesErr != nil {
		return nil, f.listByResourceNamesErr
	}
	wanted := make(map[string]struct{}, len(resourceNames))
	for _, name := range resourceNames {
		wanted[name] = struct{}{}
	}
	var result []store.Event
	for _, ev := range f.events {
		if ev.CalendarID != calendarID {
			continue
		}
		name := ev.ResourceName
		if name == "" {
			name = ev.UID
		}
		if _, ok := wanted[name]; ok {
			result = append(result, *ev)
		}
	}
	return result, nil
}

func (f *fakeEventRepo) ListForCalendar(ctx context.Context, calendarID int64) ([]store.Event, error) {
	f.listForCalendarCalls++
	var result []store.Event
	for _, ev := range f.events {
		if ev.CalendarID != calendarID {
			continue
		}
		copy := *ev
		result = append(result, copy)
	}
	return result, nil
}

func (f *fakeEventRepo) ListForCalendarPageAfter(ctx context.Context, calendarID, afterID int64, limit int, filter store.EventFilter) ([]store.Event, error) {
	f.pageLookupCount++
	if f.listPageErr != nil {
		return nil, f.listPageErr
	}
	var result []store.Event
	for _, event := range f.events {
		if event.CalendarID == calendarID && (event.ID > afterID || afterID == 0 && event.ID == 0) && f.keeps(*event, filter) {
			result = append(result, *event)
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
	return truncateToLimit(result, limit), nil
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
	if filter.Start != nil {
		latest := firstNonNilTime(recurrenceUntil, dtend)
		if latest != nil && latest.Before(*filter.Start) {
			return false
		}
	}
	if filter.End != nil {
		earliest := firstNonNilTime(recurrenceStart, dtstart)
		if earliest != nil && earliest.After(*filter.End) {
			return false
		}
	}
	return true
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
	if f.listChangesErr != nil {
		return store.SyncChanges[store.Event]{}, f.listChangesErr
	}
	var members []store.Event
	for _, ev := range f.events {
		if ev.CalendarID == calendarID {
			members = append(members, *ev)
		}
	}
	var tombstones []store.DeletedResource
	if removals {
		tombstones = f.tombstones.collectionTombstones("event", calendarID)
	}
	return fakeChangesAfter(members, func(ev store.Event) time.Time { return ev.LastModified }, func(ev store.Event) int64 { return ev.ID }, eventResourceName, tombstones, after, limit), nil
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
	for key, existing := range f.events {
		if existing.CalendarID != toCalendarID || existing.UID == uid {
			continue
		}
		name := existing.ResourceName
		if name == "" {
			name = existing.UID
		}
		if destResourceName != "" && name == destResourceName {
			if f.overwriteMoveDeletedRepo != nil {
				f.overwriteMoveDeletedRepo.deleted = append(f.overwriteMoveDeletedRepo.deleted, store.DeletedResource{
					ResourceType: "event",
					CollectionID: toCalendarID,
					UID:          existing.UID,
					ResourceName: name,
					DeletedAt:    time.Now(),
				})
			}
			delete(f.events, key)
		}
	}
	delete(f.events, oldKey)
	ev.CalendarID = toCalendarID
	if destResourceName != "" {
		ev.ResourceName = destResourceName
	}
	f.events[f.key(toCalendarID, uid)] = ev
	return nil
}

func (f *fakeEventRepo) TransferCalendarObject(ctx context.Context, transfer store.CalendarObjectTransfer) (*store.CalendarObjectTransferResult, error) {
	if transfer.Operation == store.CalendarObjectCopy && f.copyErr != nil {
		return nil, f.copyErr
	}
	if transfer.Operation == store.CalendarObjectMove && f.moveErr != nil {
		return nil, f.moveErr
	}
	source, err := f.GetByResourceName(ctx, transfer.SourceCalendarID, transfer.SourceResourceName)
	if err != nil {
		return nil, err
	}
	if source == nil || source.UID != transfer.SourceUID || source.ETag != transfer.ExpectedSourceETag || source.RawICAL != transfer.RawICAL {
		return nil, store.ErrResourceStateChanged
	}
	destination, err := f.GetByResourceName(ctx, transfer.DestinationCalendarID, transfer.DestinationResourceName)
	if err != nil {
		return nil, err
	}
	if transfer.ExpectedDestination.Exists != (destination != nil) || destination != nil && (destination.UID != transfer.ExpectedDestination.UID || destination.ETag != transfer.ExpectedDestination.ETag) {
		return nil, store.ErrResourceStateChanged
	}
	if destination != nil && !transfer.Overwrite {
		return nil, store.ErrPreconditionFailed
	}
	byUID, err := f.GetByUID(ctx, transfer.DestinationCalendarID, source.UID)
	if err != nil {
		return nil, err
	}
	if byUID != nil && !(byUID.CalendarID == source.CalendarID && eventResourceName(*byUID) == eventResourceName(*source)) && eventResourceName(*byUID) != transfer.DestinationResourceName {
		return &store.CalendarObjectTransferResult{Conflict: byUID}, store.ErrUIDConflict
	}
	if transfer.Operation == store.CalendarObjectCopy && transfer.SourceCalendarID == transfer.DestinationCalendarID {
		return &store.CalendarObjectTransferResult{Conflict: source}, store.ErrUIDConflict
	}
	created := destination == nil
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
	return &store.CalendarObjectTransferResult{Event: &copy, Created: created}, nil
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

func (e *errorEventRepo) ListByResourceNames(ctx context.Context, calendarID int64, resourceNames []string) ([]store.Event, error) {
	return nil, errors.New("fail")
}

func (e *errorEventRepo) ListForCalendar(ctx context.Context, calendarID int64) ([]store.Event, error) {
	return nil, errors.New("fail")
}
func (e *errorEventRepo) ListForCalendarPageAfter(context.Context, int64, int64, int, store.EventFilter) ([]store.Event, error) {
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
