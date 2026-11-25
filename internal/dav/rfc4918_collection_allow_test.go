package dav

import (
	"strings"
	"testing"
)

// A calendar or address book collection answers GET and HEAD with 405, so
// OPTIONS must not advertise them there (RFC 9110 §10.2.1: Allow lists the
// methods the target resource supports).
func TestRFC4918_CollectionAllowOmitsGetAndHead(t *testing.T) {
	for _, path := range []string{"/dav/calendars/1", "/dav/addressbooks/1"} {
		allow := (*DavServer)(nil).allowHeaderForPath(path)
		for _, method := range []string{"GET", "HEAD"} {
			if containsAllowMethod(allow, method) {
				t.Errorf("Allow for %s = %q, lists %s", path, allow, method)
			}
		}
		if !containsAllowMethod(allow, "PROPFIND") {
			t.Errorf("Allow for %s = %q, missing PROPFIND", path, allow)
		}
	}
	for _, path := range []string{"/dav/calendars/1/event.ics", "/dav/addressbooks/1/card.vcf"} {
		allow := (*DavServer)(nil).allowHeaderForPath(path)
		if !containsAllowMethod(allow, "GET") || !containsAllowMethod(allow, "HEAD") {
			t.Errorf("Allow for object %s = %q, must list GET and HEAD", path, allow)
		}
	}
}

func containsAllowMethod(allow, method string) bool {
	for _, m := range strings.Split(allow, ",") {
		if strings.TrimSpace(m) == method {
			return true
		}
	}
	return false
}
