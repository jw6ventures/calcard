package dav

import (
	"net/http"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 4918 §10.4.4 matches a state token to the resource its tag names, but
// RFC 3744 §3.1 keeps a resource's state from a principal who may not read
// it: a tagged list naming an unreadable resource gets the same answer
// whether the lock token it names is still active there or not, while a
// reader's still matches.
func TestRFC4918_TaggedLockTokenOnUnreadableResourceDisclosesNothing(t *testing.T) {
	const foreignToken = "opaquelocktoken:foreign-active"
	for _, d := range conditionalDomains {
		ownTarget := map[string]string{"calendar": "/dav/calendars/9/new.ics", "address book": "/dav/addressbooks/10/new.vcf"}[d.name]
		send := func(user *store.User, grants []store.ACLEntry, target, token string) int {
			f := newConditionalFixture(&store.Lock{
				Token: foreignToken, ResourcePath: d.lockPath("event"), UserID: conditionalOwner.ID,
				LockScope: "exclusive", LockType: "write", Depth: "0", ExpiresAt: time.Now().Add(time.Hour),
			})
			f.acl.entries = grants
			f.calendars.calendars[9] = &store.Calendar{ID: 9, UserID: conditionalStranger.ID, Name: "Mine", UpdatedAt: conditionalCollectionUpdated}
			f.books.books[10] = &store.AddressBook{ID: 10, UserID: conditionalStranger.ID, Name: "Mine", UpdatedAt: conditionalCollectionUpdated}
			header := map[string]string{"If": "<" + d.member("event") + "> (<" + token + ">)", "Content-Type": d.contentType}
			return f.serveAs(user, http.MethodPut, target, d.body("new"), header).Code
		}
		t.Run(d.name+"/non-reader", func(t *testing.T) {
			active := send(conditionalStranger, nil, ownTarget, foreignToken)
			unknown := send(conditionalStranger, nil, ownTarget, "opaquelocktoken:unknown")
			if active != unknown || active != http.StatusPreconditionFailed {
				t.Fatalf("active token = %d, unknown token = %d; want both 412", active, unknown)
			}
		})
		t.Run(d.name+"/reader", func(t *testing.T) {
			grants := []store.ACLEntry{{ResourcePath: d.collection, PrincipalHref: "/dav/principals/9/", IsGrant: true, Privilege: "read"}}
			if code := send(conditionalStranger, grants, ownTarget, foreignToken); code >= http.StatusMultipleChoices {
				t.Fatalf("reader's active token = %d, want success", code)
			}
			if code := send(conditionalStranger, grants, ownTarget, "opaquelocktoken:unknown"); code != http.StatusPreconditionFailed {
				t.Fatalf("reader's unknown token = %d, want 412", code)
			}
		})
	}
}
