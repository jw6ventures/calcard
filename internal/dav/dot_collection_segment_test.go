package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// A collection segment that trims to "." or ".." would resolve, through the
// pending path a missing collection's locks are kept at, to the pending scope
// of the requester or of every user. It names no collection: a LOCK there is
// 404 and locks nothing, so it cannot block another user's MKCOL, MKCALENDAR
// or LOCK of a collection still to be created, and no other method addresses
// a collection there either.
func TestDotCollectionSegmentNamesNoCollection(t *testing.T) {
	bodies := map[string]string{
		"PROPPATCH": `<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><D:displayname>x</D:displayname></D:prop></D:set></D:propertyupdate>`,
		"ACL":       `<D:acl xmlns:D="DAV:"/>`,
	}
	for _, target := range []string{"/dav/addressbooks/%20../", "/dav/addressbooks/%20./", "/dav/calendars/%20../", "/dav/calendars/%20./"} {
		for _, depth := range []string{"infinity", "0"} {
			t.Run(target+" LOCK depth "+depth, func(t *testing.T) {
				h, locks := withdrawnLockServer()
				rr := requestAsUser(h, &store.User{ID: 1}, "LOCK", target, exclusiveWriteLockBody, map[string]string{"Depth": depth})
				if rr.Code != http.StatusNotFound || len(locks.locks) != 0 {
					t.Fatalf("LOCK = %d with locks %v, want 404 and none: %s", rr.Code, locks.locks, rr.Body.String())
				}
				other := &store.User{ID: 2}
				for _, write := range []struct{ method, target, body string }{
					{"MKCOL", "/dav/addressbooks/New/", ""},
					{"MKCALENDAR", "/dav/calendars/New/", ""},
					{"LOCK", "/dav/addressbooks/Other/", exclusiveWriteLockBody},
				} {
					if rr := requestAsUser(h, other, write.method, write.target, write.body, map[string]string{"Depth": "0"}); rr.Code != http.StatusCreated {
						t.Errorf("user 2 %s %s = %d, want 201: %s", write.method, write.target, rr.Code, rr.Body.String())
					}
				}
			})
		}
		t.Run(target+" other methods", func(t *testing.T) {
			h, locks := withdrawnLockServer()
			// A PUT, and a DELETE of an address book segment, are refused by
			// the methods a collection path allows before the segment is
			// resolved; every other method resolves it and finds nothing.
			deleteWant := http.StatusNotFound
			if strings.HasPrefix(target, "/dav/addressbooks/") {
				deleteWant = http.StatusMethodNotAllowed
			}
			for _, tc := range []struct {
				method string
				want   int
			}{
				{"PROPFIND", http.StatusNotFound},
				{"PROPPATCH", http.StatusNotFound},
				{"UNLOCK", http.StatusNotFound},
				{"ACL", http.StatusNotFound},
				{"DELETE", deleteWant},
				{"PUT", http.StatusMethodNotAllowed},
			} {
				rr := requestAsUser(h, &store.User{ID: 1}, tc.method, target, bodies[tc.method], map[string]string{"Depth": "0", "Lock-Token": "<opaquelocktoken:none>"})
				if rr.Code != tc.want {
					t.Errorf("%s %s = %d, want %d: %s", tc.method, target, rr.Code, tc.want, rr.Body.String())
				}
			}
			if len(locks.locks) != 0 {
				t.Fatalf("locks = %v, want none", locks.locks)
			}
		})
	}
}
