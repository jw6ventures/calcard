package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 4918 §10.4.3: a list holds when every condition in it does, Not
// reverses one condition, the lists are ORed, and a header that holds for no
// list fails the request with 412 and changes nothing. §10.4.4 matches an
// entity tag to the resource's, and a list about an unmapped URL is about a
// resource without the state named (§10.4.11).
func TestRFC4918_IfHeaderConditionsDecideAWrite(t *testing.T) {
	missing := func(d conditionalDomain) string { return "<" + d.member("missing") + ">" }
	for _, tc := range []struct {
		name  string
		value func(d conditionalDomain) string
		holds bool
	}{
		{name: "matching entity tag", value: fixed(`(["e1"])`), holds: true},
		{name: "other entity tag", value: fixed(`(["bogus"])`)},
		// §10.4.4 allows either comparison; the weak one is used, so the weak
		// form of the stored tag matches it.
		{name: "weak form of the entity tag", value: fixed(`([W/"e1"])`), holds: true},
		{name: "second list holds", value: fixed(`(["bogus"]) (["e1"])`), holds: true},
		{name: "no list holds", value: fixed(`(["b1"]) (["b2"])`)},
		{name: "negated matching entity tag", value: fixed(`(Not ["e1"])`)},
		{name: "negated other entity tag", value: fixed(`(Not ["other"])`), holds: true},
		{name: "no-lock on an unlocked resource", value: fixed(`(<DAV:no-lock>)`)},
		{name: "negated no-lock on an unlocked resource", value: fixed(`(Not <DAV:no-lock>)`), holds: true},
		{name: "unknown lock token on an unlocked resource", value: fixed(`(<opaquelocktoken:unknown>)`)},
		{name: "entity tag of an unmapped URL", value: func(d conditionalDomain) string { return missing(d) + ` (["4217"])` }},
		{name: "negated entity tag of an unmapped URL", value: func(d conditionalDomain) string { return missing(d) + ` (Not ["4217"])` }, holds: true},
		{name: "state token of an unmapped URL", value: func(d conditionalDomain) string { return missing(d) + ` (<opaquelocktoken:x>)` }},
		{name: "negated state token of an unmapped URL", value: func(d conditionalDomain) string { return missing(d) + ` (Not <opaquelocktoken:x>)` }, holds: true},
	} {
		for _, dm := range domainMethods(http.MethodPut, http.MethodDelete) {
			t.Run(dm.String()+"/"+tc.name, func(t *testing.T) {
				assertIfHeaderDecidesWrite(t, dm.domain, dm.method, tc.value(dm.domain), tc.holds)
			})
		}
	}
}

func fixed(value string) func(conditionalDomain) string {
	return func(conditionalDomain) string { return value }
}

// assertIfHeaderDecidesWrite sends a PUT replacing, or a DELETE of, the
// fixture's existing object with the If header value, and checks it succeeds
// when holds and otherwise gets 412 having changed nothing.
func assertIfHeaderDecidesWrite(t *testing.T, d conditionalDomain, method, value string, holds bool) {
	t.Helper()
	f := newConditionalFixture()
	before := f.state()
	body := ""
	header := ifHeader(value)
	if method == http.MethodPut {
		body, header = d.changed(), d.withContentType(header)
	}
	want := http.StatusPreconditionFailed
	if holds {
		want = http.StatusNoContent
	}
	f.assertOutcome(t, f.serve(method, d.member("event"), body, header), want, before)
}

// A lock token matches a resource within the lock's scope (§10.4.4). With the
// requester's lock on the object, a list pairing its token with an entity tag
// holds only when both conditions do (§10.4.3), and §10.4.7's (Not <A> <B>)
// holds when the resource is not locked by A and is locked by B.
func TestRFC4918_IfHeaderListsAreConjunctionsOnALockedResource(t *testing.T) {
	const token = "opaquelocktoken:held"
	for _, tc := range []struct {
		name  string
		value func(d conditionalDomain) string
		want  int
	}{
		{name: "token and matching entity tag", value: fixed(`(<` + token + `> ["e1"])`), want: http.StatusNoContent},
		{name: "token and other entity tag", value: fixed(`(<` + token + `> ["bogus"])`), want: http.StatusPreconditionFailed},
		{name: "token and other weak tag beside negated no-lock and that tag", value: fixed(`(<` + token + `> [W/"bogus"]) (Not <DAV:no-lock> [W/"bogus"])`), want: http.StatusPreconditionFailed},
		{name: "tagged token and tag beside negated no-lock and tag", value: func(d conditionalDomain) string {
			return "<" + d.member("event") + `> (<` + token + `> ["e1"]) (Not <DAV:no-lock> ["e1"])`
		}, want: http.StatusNoContent},
		{name: "not locked by another and locked by the held token", value: fixed(`(Not <opaquelocktoken:other> <` + token + `>)`), want: http.StatusNoContent},
		{name: "not locked by the held token", value: fixed(`(<` + token + `> ["bogus"]) (Not <` + token + `> <opaquelocktoken:other>)`), want: http.StatusPreconditionFailed},
		// §7.5: a header that holds still leaves the lock needing its own token,
		// so a corrupt token beside the always-true idiom is refused with 423.
		{name: "corrupt token beside negated no-lock", value: fixed(`(<` + token + `-corrupt>) (Not <DAV:no-lock>)`), want: http.StatusLocked},
	} {
		for _, d := range conditionalDomains {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture(heldLock(token, d.lockPath("event"), "0"))
				before := f.state()
				f.assertOutcome(t, f.serve(http.MethodDelete, d.member("event"), "", ifHeader(tc.value(d))), tc.want, before)
			})
		}
	}
}

// A token whose lock is gone names no state of the resource, so after LOCK
// and UNLOCK a write submitting it fails with 412 (litmus fail_cond_put_unlocked).
func TestRFC4918_IfHeaderWithAnUnlockedTokenFails(t *testing.T) {
	for _, d := range conditionalDomains {
		t.Run(d.name, func(t *testing.T) {
			f := newConditionalFixture()
			locked := f.serve("LOCK", d.member("event"), exclusiveWriteLockBody, nil)
			token := strings.Trim(locked.Header().Get("Lock-Token"), "<>")
			if locked.Code != http.StatusOK || token == "" {
				t.Fatalf("LOCK = %d, token %q: %s", locked.Code, token, locked.Body.String())
			}
			if rr := f.serve("UNLOCK", d.member("event"), "", map[string]string{"Lock-Token": "<" + token + ">"}); rr.Code != http.StatusNoContent {
				t.Fatalf("UNLOCK = %d: %s", rr.Code, rr.Body.String())
			}
			before := f.state()
			rr := f.serve(http.MethodPut, d.member("event"), d.body("event"), d.withContentType(ifHeader("(<"+token+">)")))
			f.assertRefusedUnchanged(t, rr, http.StatusPreconditionFailed, before)
		})
	}
}

// RFC 6578 §5: a collection's sync token is a state token an If header may
// name. A write whose list names the collection's current token goes ahead,
// and one naming a token from before its last change fails with 412.
func TestRFC6578_IfHeaderSyncTokenGuardsMemberWrites(t *testing.T) {
	current := map[string]string{
		"calendar":     buildSyncToken("cal", 5, conditionalCollectionUpdated),
		"address book": buildSyncToken("card", 6, conditionalCollectionUpdated),
	}
	stale := map[string]string{
		"calendar":     buildSyncToken("cal", 5, conditionalCollectionUpdated.Add(-1)),
		"address book": buildSyncToken("card", 6, conditionalCollectionUpdated.Add(-1)),
	}
	for _, d := range conditionalDomains {
		for _, tc := range []struct {
			name, method, member string
			wantCurrent          int
		}{
			{name: "PUT of a new member", method: http.MethodPut, member: "new", wantCurrent: http.StatusCreated},
			{name: "DELETE of a member", method: http.MethodDelete, member: "event", wantCurrent: http.StatusNoContent},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				send := func(f *conditionalFixture, token string) int {
					t.Helper()
					header := ifHeader("<" + d.collection + "/> (<" + token + ">)")
					body := ""
					if tc.method == http.MethodPut {
						body, header = d.body(tc.member), d.withContentType(header)
					}
					return f.serve(tc.method, d.member(tc.member), body, header).Code
				}
				f := newConditionalFixture()
				before := f.state()
				if got := send(f, stale[d.name]); got != http.StatusPreconditionFailed || f.state() != before {
					t.Fatalf("with a stale sync token: %d, state changed %t; want 412 and no change", got, f.state() != before)
				}
				if got := send(f, current[d.name]); got != tc.wantCurrent {
					t.Fatalf("with the current sync token: %d, want %d", got, tc.wantCurrent)
				}
			})
		}
	}
}

// RFC 4918 §8.1 and §10.6: authorization comes before any conditional header,
// so a principal refused the write is refused the same way whatever its If
// header says, and learns nothing of the resource's state from it.
func TestRFC4918_IfHeaderIsEvaluatedOnlyOnceTheWriteIsAuthorized(t *testing.T) {
	stranger := &store.User{ID: 9, PrimaryEmail: "stranger@example.com"}
	for _, d := range conditionalDomains {
		t.Run(d.name, func(t *testing.T) {
			f := newConditionalFixture()
			put := func(header map[string]string) int {
				return f.serveAs(stranger, http.MethodPut, d.member("event"), d.body("event"), d.withContentType(header)).Code
			}
			unconditional := put(nil)
			if unconditional != http.StatusForbidden && unconditional != http.StatusNotFound {
				t.Fatalf("stranger PUT = %d, want a refusal", unconditional)
			}
			for _, value := range []string{`(["bogus"])`, `(["e1"])`, `(Not ["e1"])`} {
				if got := put(ifHeader(value)); got != unconditional {
					t.Errorf("stranger PUT with If: %s = %d, want %d as without it", value, got, unconditional)
				}
			}
		})
	}
}
