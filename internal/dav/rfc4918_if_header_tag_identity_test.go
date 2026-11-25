package dav

import (
	"net/http"
	"strings"
	"testing"
)

// RFC 4918 §10.4.4 evaluates a tagged list against the resource its tag
// names, and RFC 3986 §6 makes an object resource's name followed by "/"
// another URI, one the dispatcher answers 404 for. Such a tag names no
// resource, so it has no entity tag to match and Not of any state holds;
// cleaning it into the object's own path would borrow that object's state.
// A collection is named alike with or without its trailing slash.
func TestRFC4918_IfTagNamesResourceByIdentity(t *testing.T) {
	const collectionToken = "opaquelocktoken:collection"
	for _, d := range conditionalDomains {
		source, destination := d.member("event"), d.other+"/event"+d.extension
		for _, tc := range []struct {
			name, value string
			want        int
		}{
			{name: "member tag with its entity tag", value: "<" + source + `> (["e1"])`, want: http.StatusCreated},
			{name: "member tag with a trailing slash", value: "<" + source + `/> (["e1"])`, want: http.StatusPreconditionFailed},
			{name: "Not of a trailing-slash member tag", value: "<" + source + `/> (Not ["e1"])`, want: http.StatusCreated},
			{name: "collection tag without a slash", value: "<" + d.collection + "> (<" + collectionToken + ">)", want: http.StatusCreated},
			{name: "collection tag with a slash", value: "<" + d.collection + "/> (<" + collectionToken + ">)", want: http.StatusCreated},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				f := newConditionalFixture()
				if strings.HasPrefix(tc.name, "collection") {
					f = newConditionalFixture(heldLock(collectionToken, d.collection, "infinity"))
				}
				before := f.state()
				f.assertOutcome(t, f.serve("MOVE", source, "", map[string]string{"Destination": destination, "If": tc.value}), tc.want, before)
			})
		}
	}
}
