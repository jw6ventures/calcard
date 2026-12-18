package dav

import (
	"database/sql/driver"
	"fmt"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

const expandOwnerDisplayName = `<D:expand-property xmlns:D="DAV:"><D:property name="owner"><D:property name="displayname"/></D:property></D:expand-property>`

// RFC 3253 section 3.6 applies a REPORT carrying a Depth header to the
// collection and to each member the Depth reaches, answering 207, and a
// missing Depth means Depth 0. RFC 4918 section 10.2 allows only 0, 1 and
// infinity.
func TestExpandPropertyHonoursTheDepthHeader(t *testing.T) {
	owner := &store.User{ID: 1, FullName: "Owner"}
	tests := []struct {
		name, target, depth string
		status              int
		want                []string
	}{
		{"no Depth on a calendar", "/dav/calendars/5/", "", http.StatusMultiStatus, []string{"/dav/calendars/5/"}},
		{"Depth 0 on a calendar", "/dav/calendars/5/", "0", http.StatusMultiStatus, []string{"/dav/calendars/5/"}},
		{"Depth 1 on a calendar", "/dav/calendars/5/", "1", http.StatusMultiStatus, []string{"/dav/calendars/5/", "/dav/calendars/5/event.ics"}},
		{"Depth infinity on an address book", "/dav/addressbooks/6/", "infinity", http.StatusMultiStatus, []string{"/dav/addressbooks/6/", "/dav/addressbooks/6/event.vcf"}},
		{"Depth 2", "/dav/calendars/5/", "2", http.StatusBadRequest, nil},
		{"Depth foo", "/dav/calendars/5/", "foo", http.StatusBadRequest, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			rr := serveDirectAs(objectWriteServer(&fakeLockRepo{}, nil), owner, "REPORT", tc.target, tc.depth, expandOwnerDisplayName)
			if rr.Code != tc.status {
				t.Fatalf("REPORT = %d, want %d: %s", rr.Code, tc.status, rr.Body.String())
			}
			if tc.status != http.StatusMultiStatus {
				return
			}
			ms := decodeMultistatus(t, rr)
			ms.assertHrefs(t, tc.want...)
			for _, href := range tc.want {
				owned := ms.responseForHref(t, href).assertPropStatus(t, davQN("owner"), http.StatusOK)
				expanded := assertSoleChild(t, owned, davQN("response"))
				responseFromElement(t, expanded).assertPropValue(t, davQN("displayname"), http.StatusOK, "Owner")
			}
		})
	}
}

// A build the request did not break is not answered 400. The generated
// birthday collection read past the candidate row limit is refused with 507
// (RFC 4918 §11.5), as PROPFIND refuses it, and a store that cannot serve the
// request answers 503 with Retry-After, which a client may retry.
func TestExpandPropertyBuildFailuresAreNotTheRequests(t *testing.T) {
	cfg := &config.Config{}
	cfg.DAV.MaxReportCandidateRows = 100
	rr := serveDirectAs(limitsBirthdayServer(cfg, 400), &store.User{ID: 1}, "REPORT", birthdayCalendarHref(), "1", expandOwnerDisplayName)
	if rr.Code != http.StatusInsufficientStorage {
		t.Fatalf("birthday collection past the candidate row limit = %d, want 507: %s", rr.Code, rr.Body.String())
	}

	h := objectWriteServer(&fakeLockRepo{}, nil)
	h.store.Events.(*fakeEventRepo).listPageErr = fmt.Errorf("list members: %w", driver.ErrBadConn)
	rr = serveDirectAs(h, &store.User{ID: 1, FullName: "Owner"}, "REPORT", "/dav/calendars/5/", "1", expandOwnerDisplayName)
	if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") == "" {
		t.Fatalf("store unavailable = %d (Retry-After %q), want 503 with Retry-After: %s", rr.Code, rr.Header().Get("Retry-After"), rr.Body.String())
	}
}

// DAV:property names its property by a local name and a separate namespace
// attribute, so a name carrying ':' is not an NCName and the request is
// malformed (RFC 3253 §3.8) at any nesting level.
func TestExpandPropertyRefusesNonNCNamePropertyNames(t *testing.T) {
	for name, body := range map[string]string{
		"top":    `<D:expand-property xmlns:D="DAV:"><D:property name="a:b:c"/></D:expand-property>`,
		"nested": `<D:expand-property xmlns:D="DAV:"><D:property name="owner"><D:property name="x:y"/></D:property></D:expand-property>`,
	} {
		t.Run(name, func(t *testing.T) {
			rr := serveDirectAs(objectWriteServer(&fakeLockRepo{}, nil), &store.User{ID: 1}, "REPORT", "/dav/calendars/5/", "0", body)
			if rr.Code != http.StatusBadRequest {
				t.Fatalf("REPORT = %d, want 400: %s", rr.Code, rr.Body.String())
			}
		})
	}
}

// A collection named by its display name is resolved through the store; a
// store that cannot answer that lookup is unavailable (503 with Retry-After),
// not evidence that the collection is absent. The lock repository is left
// out: the lock-null fallback a builder's failure falls through to resolves
// the name again, and would answer 503 for a builder that had swallowed the
// store's error.
func TestNamedCollectionLookupFailureIsStoreUnavailable(t *testing.T) {
	storeErr := fmt.Errorf("list: %w", driver.ErrBadConn)
	for _, target := range []string{"/dav/calendars/SomeName/", "/dav/addressbooks/SomeName/"} {
		for _, method := range []string{"PROPFIND", "REPORT"} {
			t.Run(method+" "+target, func(t *testing.T) {
				h := objectWriteServer(&fakeLockRepo{}, nil)
				h.store.Locks = nil
				cals := h.store.Calendars.(*fakeCalendarRepo)
				cals.listAccessibleErr, cals.listByUserErr = storeErr, storeErr
				h.store.AddressBooks.(*fakeAddressBookRepo).readErr = storeErr
				body := expandOwnerDisplayName
				if method == "PROPFIND" {
					body = `<D:propfind xmlns:D="DAV:"><D:prop><D:displayname/></D:prop></D:propfind>`
				}
				rr := serveDirectAs(h, &store.User{ID: 1, FullName: "Owner"}, method, target, "0", body)
				if rr.Code != http.StatusServiceUnavailable || rr.Header().Get("Retry-After") == "" {
					t.Fatalf("%s = %d (Retry-After %q), want 503 with Retry-After: %s", method, rr.Code, rr.Header().Get("Retry-After"), rr.Body.String())
				}
			})
		}
	}
}
