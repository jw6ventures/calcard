package dav

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

type concurrentCalendarObjectBackend struct {
	*fakeEventRepo
	mu     sync.Mutex
	events map[string]*store.Event
}

type immutableCalendarRepo struct {
	*fakeCalendarRepo
	calendar store.Calendar
}

func (r *immutableCalendarRepo) GetByID(_ context.Context, id int64) (*store.Calendar, error) {
	if id != r.calendar.ID {
		return nil, nil
	}
	copy := r.calendar
	return &copy, nil
}

func (r *immutableCalendarRepo) GetAccessible(_ context.Context, calendarID, userID int64) (*store.CalendarAccess, error) {
	if calendarID != r.calendar.ID || userID != r.calendar.UserID {
		return nil, nil
	}
	return &store.CalendarAccess{Calendar: r.calendar, Editor: true}, nil
}

func newConcurrentCalendarObjectBackend() *concurrentCalendarObjectBackend {
	return &concurrentCalendarObjectBackend{
		fakeEventRepo: &fakeEventRepo{},
		events:        make(map[string]*store.Event),
	}
}

func (b *concurrentCalendarObjectBackend) GetByUID(_ context.Context, calendarID int64, uid string) (*store.Event, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return cloneEvent(b.events[fmt.Sprintf("%d:%s", calendarID, uid)]), nil
}

func (b *concurrentCalendarObjectBackend) GetByResourceName(_ context.Context, calendarID int64, resourceName string) (*store.Event, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return cloneEvent(eventByResourceName(b.events, calendarID, resourceName)), nil
}

func (b *concurrentCalendarObjectBackend) ListMetadataByResourceNames(_ context.Context, calendarID int64, resourceNames []string) ([]store.Event, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	events := make([]store.Event, 0, len(resourceNames))
	for _, name := range resourceNames {
		if event := eventByResourceName(b.events, calendarID, name); event != nil {
			events = append(events, *event)
		}
	}
	return fakeEventMetadata(events), nil
}

func (b *concurrentCalendarObjectBackend) PutCalendarObject(_ context.Context, write store.CalendarObjectWrite) (*store.CalendarObjectWriteResult, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	existing := eventByResourceName(b.events, write.CalendarID, write.ResourceName)
	if !resourceStateMatches(write.ExpectedState, existing) {
		return nil, store.ErrResourceStateChanged
	}
	byUID := b.events[fmt.Sprintf("%d:%s", write.CalendarID, write.UID)]
	if existing != nil && existing.UID != write.UID {
		return &store.CalendarObjectWriteResult{Conflict: cloneEvent(existing)}, store.ErrUIDConflict
	}
	if byUID != nil && eventResourceName(*byUID) != write.ResourceName {
		return &store.CalendarObjectWriteResult{Conflict: cloneEvent(byUID)}, store.ErrUIDConflict
	}
	if !preconditionSatisfied(write.Precondition, existing) {
		return nil, store.ErrPreconditionFailed
	}

	id := int64(len(b.events) + 1)
	if existing != nil {
		id = existing.ID
	}
	event := &store.Event{
		ID:           id,
		CalendarID:   write.CalendarID,
		UID:          write.UID,
		ResourceName: write.ResourceName,
		RawICAL:      write.RawICAL,
		ETag:         write.ETag,
	}
	created := existing == nil
	b.events[fmt.Sprintf("%d:%s", write.CalendarID, write.UID)] = event
	return &store.CalendarObjectWriteResult{Event: cloneEvent(event), Created: created}, nil
}

// resourceStateMatches and preconditionSatisfied apply, under the backend's
// lock, the checks the PostgreSQL writer applies to the row it has locked, so
// two writers decided on the same prior state cannot both replace it.
func resourceStateMatches(state *store.CalendarObjectResourceState, existing *store.Event) bool {
	switch {
	case state == nil:
		return true
	case state.Exists != (existing != nil):
		return false
	case existing == nil:
		return true
	}
	return (state.ID == 0 || state.ID == existing.ID) &&
		(state.ETag == "" || state.ETag == existing.ETag) &&
		(state.LastModified.IsZero() || state.LastModified.Equal(existing.LastModified))
}

func preconditionSatisfied(p store.CalendarObjectPrecondition, existing *store.Event) bool {
	if p.IfMatch != nil && (existing == nil || !p.IfMatch.Any && !slices.Contains(p.IfMatch.ETags, existing.ETag)) {
		return false
	}
	return p.IfNoneMatch == nil || existing == nil || !p.IfNoneMatch.Any && !slices.Contains(p.IfNoneMatch.ETags, existing.ETag)
}

func eventByResourceName(events map[string]*store.Event, calendarID int64, resourceName string) *store.Event {
	for _, event := range events {
		if event.CalendarID == calendarID && eventResourceName(*event) == resourceName {
			return event
		}
	}
	return nil
}

func cloneEvent(event *store.Event) *store.Event {
	if event == nil {
		return nil
	}
	copy := *event
	return &copy
}

func TestConcurrent_RFC4791_ConcurrentHTTPPutsReturnOneCreatedAndUIDConflicts(t *testing.T) {
	backend := newConcurrentCalendarObjectBackend()
	calRepo := &immutableCalendarRepo{
		fakeCalendarRepo: &fakeCalendarRepo{},
		calendar:         store.Calendar{ID: 1, UserID: 1, Name: "Test"},
	}
	h := NewDavServer(Options{Store: &store.Store{
		Calendars:       calRepo,
		Events:          backend,
		CalendarObjects: backend,
	}})
	user := &store.User{ID: 1}

	const writers = 8
	type response struct {
		name string
		rr   *httptest.ResponseRecorder
	}
	responses := make([]response, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			name := fmt.Sprintf("resource-%d", i)
			body := buildCalendarObject(buildVEvent("shared-uid", fmt.Sprintf("SUMMARY:Writer %d", i)))
			req := newCalendarPutRequest("/dav/calendars/1/"+name+".ics", strings.NewReader(body))
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			responses[i] = response{name: name, rr: rr}
		}(i)
	}
	close(start)
	wg.Wait()

	created := ""
	for _, response := range responses {
		switch response.rr.Code {
		case http.StatusCreated:
			if created != "" {
				t.Fatalf("both %q and %q were created for one UID", created, response.name)
			}
			created = response.name
		case http.StatusConflict:
		default:
			t.Fatalf("PUT %q = %d, want 201 or 409: %s", response.name, response.rr.Code, response.rr.Body.String())
		}
	}
	if created == "" {
		t.Fatal("no competing PUT created the calendar object")
	}
	wantHref := "/dav/calendars/1/" + created + ".ics"
	for _, response := range responses {
		if response.name != created {
			assertUIDConflict(t, response.rr, wantHref)
		}
	}
}

func TestConcurrent_RFC4791_ConcurrentHTTPPutsReplaceExistingResource(t *testing.T) {
	backend := newConcurrentCalendarObjectBackend()
	backend.events["1:shared-uid"] = &store.Event{ID: 1, CalendarID: 1, UID: "shared-uid", ResourceName: "existing", RawICAL: buildCalendarObject(buildVEvent("shared-uid")), ETag: "stored"}
	calRepo := &immutableCalendarRepo{
		fakeCalendarRepo: &fakeCalendarRepo{},
		calendar:         store.Calendar{ID: 1, UserID: 1, Name: "Test"},
	}
	h := NewDavServer(Options{Store: &store.Store{
		Calendars:       calRepo,
		Events:          backend,
		CalendarObjects: backend,
	}})
	user := &store.User{ID: 1}

	const writers = 8
	codes := make([]int, writers)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			body := buildCalendarObject(buildVEvent("shared-uid", fmt.Sprintf("SUMMARY:Writer %d", i)))
			req := newCalendarPutRequest("/dav/calendars/1/existing.ics", strings.NewReader(body))
			req.Header.Set("If-Match", `"stored"`)
			req = req.WithContext(auth.WithUser(req.Context(), user))
			rr := httptest.NewRecorder()
			h.ServeHTTP(rr, req)
			codes[i] = rr.Code
		}(i)
	}
	close(start)
	wg.Wait()

	var replaced []int
	for i, code := range codes {
		switch code {
		case http.StatusNoContent:
			replaced = append(replaced, i)
		case http.StatusPreconditionFailed:
		default:
			t.Errorf("PUT %d = %d, want 204 replacing the stored event or 412", i, code)
		}
	}
	// Every writer's If-Match names the one ETag the stored event had, so
	// only the first replacement can hold; any further 204 lost an update.
	if len(replaced) != 1 {
		t.Fatalf("PUTs replacing the stored event = %v, want exactly one: %v", replaced, codes)
	}
	stored := backend.events["1:shared-uid"]
	if want := fmt.Sprintf("SUMMARY:Writer %d", replaced[0]); !strings.Contains(stored.RawICAL, want) {
		t.Errorf("stored event is not the body of the PUT that replaced it (%s):\n%s", want, stored.RawICAL)
	}
	if stored.ETag == "stored" {
		t.Error("stored event kept the ETag it was replaced from")
	}
}
