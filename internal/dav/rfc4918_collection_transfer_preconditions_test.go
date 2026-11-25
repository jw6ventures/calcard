package dav

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// recordingCollectionBackend counts the calendar collection transfers it is
// asked to make and makes none.
type recordingCollectionBackend struct {
	transfers int
}

func (b *recordingCollectionBackend) TransferCalendarCollection(context.Context, store.CalendarCollectionTransfer) (*store.CalendarCollectionTransferResult, error) {
	b.transfers++
	return &store.CalendarCollectionTransferResult{}, nil
}

// A calendar collection COPY or MOVE evaluates its preconditions against the
// source collection, and a tagged If list against the resource it names,
// before anything is transferred. The collection has an entity tag of no
// kind, so If-Match holds only as "*" and If-None-Match: * fails on the
// existing source (RFC 9110 §13.1.1, §13.1.2); its sync token is a state
// token for the If header (RFC 6578 §5). A collection has no modification
// date, so If-Unmodified-Since is ignored (RFC 9110 §13.1.4); replacing an
// existing destination is decided by Overwrite, not If-None-Match, which
// applies to the Request-URI only (RFC 4918 §10.6).
func TestRFC4918_CalendarCollectionTransferEvaluatesPreconditions(t *testing.T) {
	sourceToken := buildSyncToken("cal", 5, conditionalCollectionUpdated)
	destinationToken := buildSyncToken("cal", 7, conditionalCollectionUpdated)
	stale := buildSyncToken("cal", 5, conditionalCollectionUpdated.Add(-time.Second))
	for _, tc := range []struct {
		name, destination string
		header            map[string]string
		holds             bool
	}{
		{name: "If-Match naming an entity tag", header: map[string]string{"If-Match": `"x"`}},
		{name: "If-Match star", header: map[string]string{"If-Match": "*"}, holds: true},
		{name: "If-None-Match star", header: map[string]string{"If-None-Match": "*"}},
		{name: "If-Unmodified-Since in the past", header: map[string]string{"If-Unmodified-Since": "Mon, 01 Jan 2001 00:00:00 GMT"}, holds: true},
		{name: "false If entity tag", header: map[string]string{"If": `(["bogus"])`}},
		{name: "current source sync token", header: map[string]string{"If": "(<" + sourceToken + ">)"}, holds: true},
		{name: "stale source sync token", header: map[string]string{"If": "(<" + stale + ">)"}},
		{name: "destination sync token tagged to the destination", destination: "/dav/calendars/archive/", header: map[string]string{"If": "</dav/calendars/archive/> (<" + destinationToken + ">)"}, holds: true},
		{name: "source sync token tagged to the destination", destination: "/dav/calendars/archive/", header: map[string]string{"If": "</dav/calendars/archive/> (<" + sourceToken + ">)"}},
	} {
		for _, method := range []string{"COPY", "MOVE"} {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				assertCollectionTransferPreconditions(t, method, tc.destination, tc.header, tc.holds)
			})
		}
	}
}

func assertCollectionTransferPreconditions(t *testing.T, method, destination string, conditions map[string]string, holds bool) {
	t.Helper()
	f := newConditionalFixture()
	backend := &recordingCollectionBackend{}
	f.h.store.CalendarCollections = backend
	slug := "archive"
	f.calendars.calendars[7].Name, f.calendars.calendars[7].Slug = slug, &slug
	// A tag names the destination by its slug, which resolves through the
	// calendars the requester can reach.
	for _, id := range []int64{5, 7} {
		f.calendars.accessible = append(f.calendars.accessible, store.CalendarAccess{Calendar: *f.calendars.calendars[id]})
	}
	header := map[string]string{"Destination": "/dav/calendars/newcal/", "Overwrite": "T"}
	if destination != "" {
		header["Destination"] = destination
	}
	for key, value := range conditions {
		header[key] = value
	}
	rr := f.serve(method, "/dav/calendars/5/", "", header)
	if !holds {
		if rr.Code != http.StatusPreconditionFailed || backend.transfers != 0 {
			t.Fatalf("%s = %d after %d transfers, want 412 and none: %s", method, rr.Code, backend.transfers, rr.Body.String())
		}
		return
	}
	if rr.Code >= http.StatusMultipleChoices || backend.transfers != 1 {
		t.Fatalf("%s = %d after %d transfers, want success after one: %s", method, rr.Code, backend.transfers, rr.Body.String())
	}
}

// An address book collection is not a COPY or MOVE source: either method
// is refused before any precondition is read.
func TestAddressBookCollectionTransferIsRefused(t *testing.T) {
	for _, method := range []string{"COPY", "MOVE"} {
		f := newConditionalFixture()
		rr := f.serve(method, "/dav/addressbooks/6/", "", map[string]string{"Destination": "/dav/addressbooks/newbook/", "If-Match": `"x"`})
		// Address book collections are not copied or moved, so the method is
		// refused with 405 and the Allow header OPTIONS advertises (RFC 9110
		// §15.5.6), before any precondition is read.
		if rr.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s of an address book = %d, want 405: %s", method, rr.Code, rr.Body.String())
		}
		if allow := rr.Header().Get("Allow"); allow == "" || strings.Contains(allow, method) {
			t.Errorf("%s of an address book: Allow = %q, want a list without %s", method, allow, method)
		}
	}
}
