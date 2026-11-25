package dav

import (
	"net/http"
	"testing"
)

// RFC 4918 §10.4.2 and §10.4.4: a tagged list is evaluated against the
// resource its tag names, an untagged one against the Request-URI. A COPY
// whose destination the requester has locked holds with the destination's
// token tagged to the destination, and fails with 412 when the token is
// tagged to the source or to another server's resource, which has no state
// here, unless another list holds.
func TestRFC4918_TaggedIfListsAreEvaluatedAgainstTheirResource(t *testing.T) {
	const destinationToken = "opaquelocktoken:destination"
	for _, d := range conditionalDomains {
		source, destination := d.member("event"), d.other+"/event"+d.extension
		for _, tc := range []struct {
			name, value string
			want        int
		}{
			{name: "destination token tagged to the destination", value: "<" + destination + "> (<" + destinationToken + ">)", want: http.StatusCreated},
			{name: "destination token tagged to the source", value: "<" + source + "> (<" + destinationToken + ">)", want: http.StatusPreconditionFailed},
			{name: "destination token untagged", value: "(<" + destinationToken + ">)", want: http.StatusPreconditionFailed},
			{name: "destination token tagged to another server", value: "<https://other.example/x" + d.extension + "> (<" + destinationToken + ">)", want: http.StatusPreconditionFailed},
			{name: "another server's list beside the destination's", value: "<https://other.example/x" + d.extension + "> (<" + destinationToken + ">) <" + destination + "> (<" + destinationToken + ">)", want: http.StatusCreated},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture(heldLock(destinationToken, d.other+"/event", "0"))
				before := f.state()
				f.assertOutcome(t, f.serve("COPY", source, "", map[string]string{"Destination": destination, "If": tc.value}), tc.want, before)
			})
		}
	}
}

// A MOVE whose list tagged to the source names an entity tag the source does
// not have fails with 412 and leaves the source where it was (§10.4.9).
func TestRFC4918_TaggedIfListGuardsAMoveSource(t *testing.T) {
	for _, d := range conditionalDomains {
		source, destination := d.member("event"), d.other+"/event"+d.extension
		t.Run(d.name, func(t *testing.T) {
			f := newConditionalFixture()
			before := f.state()
			stale := f.serve("MOVE", source, "", map[string]string{"Destination": destination, "If": "<" + source + `> (["wrong"])`})
			f.assertRefusedUnchanged(t, stale, http.StatusPreconditionFailed, before)
			current := f.serve("MOVE", source, "", map[string]string{"Destination": destination, "If": "<" + source + `> (["e1"])`})
			if current.Code != http.StatusCreated {
				t.Fatalf("MOVE with the source's entity tag = %d, want 201: %s", current.Code, current.Body.String())
			}
		})
	}
}

// §10.4.4 matches a lock token only within its lock's scope, and a new member
// is outside a depth-0 lock on its collection, so an untagged list naming
// that lock's token fails for the member's PUT; tagged to the collection, or
// for a depth-infinity lock, the same token holds.
func TestRFC4918_CollectionLockTokenMatchesOnlyWithinItsScope(t *testing.T) {
	const collectionToken = "opaquelocktoken:collection"
	for _, d := range conditionalDomains {
		for _, tc := range []struct {
			name, depth, value string
			want               int
		}{
			{name: "depth 0, untagged", depth: "0", value: "(<" + collectionToken + ">)", want: http.StatusPreconditionFailed},
			{name: "depth 0, tagged to the collection", depth: "0", value: "<" + d.collection + "/> (<" + collectionToken + ">)", want: http.StatusCreated},
			{name: "depth infinity, untagged", depth: "infinity", value: "(<" + collectionToken + ">)", want: http.StatusCreated},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture(heldLock(collectionToken, d.collection, tc.depth))
				before := f.state()
				f.assertOutcome(t, f.serve(http.MethodPut, d.member("new"), d.body("new"), d.withContentType(ifHeader(tc.value))), tc.want, before)
			})
		}
	}
}
