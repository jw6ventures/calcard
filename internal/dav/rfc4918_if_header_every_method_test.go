package dav

import (
	"net/http"
	"testing"
)

const conditionalLockToken = "opaquelocktoken:held-by-owner"

const conditionalACLBody = `<?xml version="1.0" encoding="utf-8"?>
<D:acl xmlns:D="DAV:"><D:ace>
  <D:principal><D:href>/dav/principals/2/</D:href></D:principal>
  <D:grant><D:privilege><D:read/></D:privilege></D:grant>
</D:ace></D:acl>`

const conditionalProppatchBody = `<?xml version="1.0" encoding="utf-8"?>
<D:propertyupdate xmlns:D="DAV:"><D:set><D:prop><D:displayname>Renamed</D:displayname></D:prop></D:set></D:propertyupdate>`

// conditionalWrite is one write of each kind a DAV method makes, against a
// conditionalFixture. A write that needs the requester's lock to exist names
// its root in locked, and its If header lists then carry the lock's token.
type conditionalWrite struct {
	name, method, target, body string
	header                     map[string]string
	locked                     string
	want                       int
}

func conditionalWrites() []conditionalWrite {
	return []conditionalWrite{
		{name: "DELETE of a member", method: http.MethodDelete, target: "/dav/calendars/5/event.ics", want: http.StatusNoContent},
		{name: "DELETE of a calendar collection", method: http.MethodDelete, target: "/dav/calendars/5/", want: http.StatusNoContent},
		{name: "PROPPATCH of a calendar", method: "PROPPATCH", target: "/dav/calendars/5/", body: conditionalProppatchBody, want: http.StatusMultiStatus},
		{name: "PROPPATCH of an address book", method: "PROPPATCH", target: "/dav/addressbooks/6/", body: conditionalProppatchBody, want: http.StatusMultiStatus},
		{name: "MKCOL", method: "MKCOL", target: "/dav/addressbooks/NewBook", want: http.StatusCreated},
		{name: "MKCALENDAR", method: "MKCALENDAR", target: "/dav/calendars/NewCal", want: http.StatusCreated},
		{name: "COPY", method: "COPY", target: "/dav/calendars/5/event.ics", header: map[string]string{"Destination": "/dav/calendars/7/event.ics"}, want: http.StatusCreated},
		{name: "MOVE", method: "MOVE", target: "/dav/addressbooks/6/event.vcf", header: map[string]string{"Destination": "/dav/addressbooks/8/event.vcf"}, want: http.StatusCreated},
		{name: "ACL", method: "ACL", target: "/dav/calendars/5/", body: conditionalACLBody, want: http.StatusOK},
		{name: "LOCK creating a lock", method: "LOCK", target: "/dav/calendars/5/event.ics", body: exclusiveWriteLockBody, want: http.StatusOK},
		{name: "LOCK refreshing a lock", method: "LOCK", target: "/dav/calendars/5/event.ics", locked: "/dav/calendars/5/event", want: http.StatusOK},
		{name: "UNLOCK", method: "UNLOCK", target: "/dav/calendars/5/event.ics", locked: "/dav/calendars/5/event",
			header: map[string]string{"Lock-Token": "<" + conditionalLockToken + ">"}, want: http.StatusNoContent},
	}
}

// RFC 4918 §10.4 gives the If header its meaning on every method, and §9.11
// on UNLOCK too: a header that holds for no list fails each write with 412
// and changes nothing, and the same write with a header that holds succeeds.
func TestRFC4918_FalseIfHeaderFailsEveryWriteMethod(t *testing.T) {
	for _, write := range conditionalWrites() {
		t.Run(write.name, func(t *testing.T) {
			falseList, trueList := `(["bogus"])`, `(Not ["bogus"])`
			if write.locked != "" {
				falseList, trueList = `(<`+conditionalLockToken+`> ["bogus"])`, `(<`+conditionalLockToken+`>)`
			}
			f := write.fixture()
			before := f.state()
			f.assertRefusedUnchanged(t, f.serve(write.method, write.target, write.body, write.withHeader("If", falseList)), http.StatusPreconditionFailed, before)
			if rr := f.serve(write.method, write.target, write.body, write.withHeader("If", trueList)); rr.Code != write.want {
				t.Fatalf("with If: %s = %d, want %d: %s", trueList, rr.Code, write.want, rr.Body.String())
			}
		})
	}
}

// RFC 9110 §13.1.1 and RFC 4918 Appendix D.1: If-Match holds only for an
// existing resource with a matching entity tag, so a LOCK with If-Match: *
// on an unmapped URL fails with 412 and leaves no lock-null resource, and so
// does one with a stale If-Match on an existing object.
func TestRFC9110_LockHonoursIfMatch(t *testing.T) {
	for _, tc := range []struct{ name, target, ifMatch string }{
		{name: "star on an unmapped URL", target: "/dav/calendars/5/new.ics", ifMatch: "*"},
		{name: "stale entity tag", target: "/dav/calendars/5/event.ics", ifMatch: `"stale"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newConditionalFixture()
			before := f.state()
			rr := f.serve("LOCK", tc.target, exclusiveWriteLockBody, map[string]string{"If-Match": tc.ifMatch})
			f.assertRefusedUnchanged(t, rr, http.StatusPreconditionFailed, before)
		})
	}
	f := newConditionalFixture()
	if rr := f.serve("LOCK", "/dav/calendars/5/event.ics", exclusiveWriteLockBody, map[string]string{"If-Match": `"e1"`}); rr.Code != http.StatusOK {
		t.Fatalf("LOCK with the current If-Match = %d, want 200: %s", rr.Code, rr.Body.String())
	}
}

func (w conditionalWrite) fixture() *conditionalFixture {
	if w.locked == "" {
		return newConditionalFixture()
	}
	return newConditionalFixture(heldLock(conditionalLockToken, w.locked, "0"))
}

func (w conditionalWrite) withHeader(key, value string) map[string]string {
	header := map[string]string{key: value}
	for k, v := range w.header {
		header[k] = v
	}
	return header
}

// RFC 9110 §13.2.1 evaluates preconditions before the request content is
// processed, so a LOCK whose precondition fails answers 412 whatever its
// lockinfo body says.
func TestRFC9110_LockEvaluatesPreconditionsBeforeItsBody(t *testing.T) {
	for _, body := range []string{"<not-xml", `<?xml version="1.0"?><D:lockinfo xmlns:D="DAV:"/>`} {
		f := newConditionalFixture()
		before := f.state()
		rr := f.serve("LOCK", "/dav/calendars/5/event.ics", body, map[string]string{"If-Match": `"stale"`})
		f.assertRefusedUnchanged(t, rr, http.StatusPreconditionFailed, before)
	}
}
