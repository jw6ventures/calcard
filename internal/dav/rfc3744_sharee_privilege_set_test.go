package dav

import (
	"encoding/xml"
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// The grants the sharing UI writes for a calendar or address book share, by
// role. They name no read-current-user-privilege-set: DAV:read contains it, so
// a sharee reads its own privileges on the collection, which clients use to
// show a share as read-only or writable (RFC 3744 section 3.7).
var uiSharePresets = []struct {
	name       string
	collection string
	grants     []string
	want       []xml.Name
}{
	{
		name: "calendar viewer", collection: "/dav/calendars/5", grants: []string{"read", "read-free-busy"},
		want: []xml.Name{davQN("read"), calQN("read-free-busy"), davQN("read-current-user-privilege-set")},
	},
	{
		name: "calendar editor", collection: "/dav/calendars/5", grants: []string{"read", "read-free-busy", "write"},
		want: []xml.Name{davQN("read"), calQN("read-free-busy"), davQN("read-current-user-privilege-set"), davQN("write"), davQN("write-content"), davQN("write-properties"), davQN("bind"), davQN("unbind")},
	},
	{
		name: "address book viewer", collection: "/dav/addressbooks/6", grants: []string{"read"},
		want: []xml.Name{davQN("read"), calQN("read-free-busy"), davQN("read-current-user-privilege-set")},
	},
	{
		name: "address book editor", collection: "/dav/addressbooks/6", grants: []string{"read", "write"},
		want: []xml.Name{davQN("read"), calQN("read-free-busy"), davQN("read-current-user-privilege-set"), davQN("write"), davQN("write-content"), davQN("write-properties"), davQN("bind"), davQN("unbind")},
	},
}

func TestShareeReadsItsCurrentUserPrivilegeSetOnAUIShare(t *testing.T) {
	const body = `<D:propfind xmlns:D="DAV:"><D:prop><D:current-user-privilege-set/></D:prop></D:propfind>`
	delegate := &store.User{ID: 2}
	for _, preset := range uiSharePresets {
		t.Run(preset.name, func(t *testing.T) {
			entries := make([]store.ACLEntry, 0, len(preset.grants))
			for _, privilege := range preset.grants {
				entries = append(entries, delegateACE(preset.collection, privilege, true))
			}
			h := objectWriteServer(&fakeLockRepo{}, entries)
			for _, target := range []string{preset.collection + "/", preset.collection + "/event" + objectExtension(preset.collection)} {
				rr := serveDirectAs(h.ServeHTTP, delegate, "PROPFIND", target, "0", body)
				if rr.Code != http.StatusMultiStatus {
					t.Fatalf("PROPFIND %s = %d, want 207: %s", target, rr.Code, rr.Body.String())
				}
				assertStrictMultistatus(t, rr.Body.Bytes(), []xml.Name{davQN("current-user-privilege-set")})
				decodeMultistatus(t, rr).responseForHref(t, target).assertPrivileges(t, preset.want...)
			}
		})
	}
}

func objectExtension(collection string) string {
	if collection == "/dav/calendars/5" {
		return ".ics"
	}
	return ".vcf"
}
