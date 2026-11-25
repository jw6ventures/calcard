package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// A legacy contact stored under a member name holding a slash is listed by
// PROPFIND with the slash escaped (RFC 3986 §2.2), so that one segment names
// it. GET and HEAD of the advertised href read it like any member; the same
// path with a literal slash is two segments and names nothing; and the escaped
// href stays read-only, as no new member may be written under such a name.
func TestLegacySlashMemberIsReadableAtItsEscapedHref(t *testing.T) {
	h, user := memberIdentityServer()
	h.store.Contacts.(*fakeContactRepo).contacts["5:legacy-team"] = &store.Contact{ID: 9, AddressBookID: 5, UID: "legacy-team", ResourceName: "team/alice", RawVCard: buildVCard("3.0", "UID:legacy-team", "FN:Alice"), ETag: "team-etag"}
	const href = "/dav/addressbooks/5/team%2Falice.vcf"

	propfind := serveDirectAs(h.Propfind, user, "PROPFIND", "/dav/addressbooks/5/", "1", getetagPropfind)
	decodeMultistatus(t, propfind).responseForHref(t, href).assertPropstatNames(t, http.StatusOK, davQN("getetag"))

	get := serveDirectAs(h.Get, user, http.MethodGet, href, "", "")
	if get.Code != http.StatusOK || !strings.Contains(get.Body.String(), "UID:legacy-team") {
		t.Fatalf("GET %s = %d, want the stored card: %s", href, get.Code, get.Body.String())
	}
	head := serveDirectAs(h.Head, user, http.MethodHead, href, "", "")
	if head.Code != http.StatusOK || head.Header().Get("ETag") != get.Header().Get("ETag") || head.Header().Get("ETag") == "" {
		t.Fatalf("HEAD %s = %d with ETag %q, want 200 with GET's ETag %q", href, head.Code, head.Header().Get("ETag"), get.Header().Get("ETag"))
	}

	if rr := serveDirectAs(h.Get, user, http.MethodGet, "/dav/addressbooks/5/team/alice.vcf", "", ""); rr.Code != http.StatusNotFound {
		t.Errorf("GET with a literal slash = %d, want 404: %s", rr.Code, rr.Body.String())
	}
	if rr := putMember(h, user, href, "legacy-team"); rr.Code != http.StatusForbidden {
		t.Errorf("PUT %s = %d, want 403: %s", href, rr.Code, rr.Body.String())
	}
	if rr := serveDirectAs(h.Delete, user, http.MethodDelete, href, "", ""); rr.Code != http.StatusForbidden {
		t.Errorf("DELETE %s = %d, want 403: %s", href, rr.Code, rr.Body.String())
	}
}
