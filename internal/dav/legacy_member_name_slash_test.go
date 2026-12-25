package dav

import (
	"net/http"
	"net/http/httptest"
	"slices"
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

	propfind := serveDirectAs(h, user, "PROPFIND", "/dav/addressbooks/5/", "1", getetagPropfind)
	decodeMultistatus(t, propfind).responseForHref(t, href).assertPropstatNames(t, http.StatusOK, davQN("getetag"))

	get := serveDirectAs(h, user, http.MethodGet, href, "", "")
	if get.Code != http.StatusOK || !strings.Contains(get.Body.String(), "UID:legacy-team") {
		t.Fatalf("GET %s = %d, want the stored card: %s", href, get.Code, get.Body.String())
	}
	head := serveDirectAs(h, user, http.MethodHead, href, "", "")
	if head.Code != http.StatusOK || head.Header().Get("ETag") != get.Header().Get("ETag") || head.Header().Get("ETag") == "" {
		t.Fatalf("HEAD %s = %d with ETag %q, want 200 with GET's ETag %q", href, head.Code, head.Header().Get("ETag"), get.Header().Get("ETag"))
	}

	if rr := serveDirectAs(h, user, http.MethodGet, "/dav/addressbooks/5/team/alice.vcf", "", ""); rr.Code != http.StatusNotFound {
		t.Errorf("GET with a literal slash = %d, want 404: %s", rr.Code, rr.Body.String())
	}
	if rr := putMember(h, user, href, "legacy-team"); rr.Code != http.StatusForbidden {
		t.Errorf("PUT %s = %d, want 403: %s", href, rr.Code, rr.Body.String())
	}
	if rr := serveDirectAs(h, user, http.MethodDelete, href, "", ""); rr.Code != http.StatusForbidden {
		t.Errorf("DELETE %s = %d, want 403: %s", href, rr.Code, rr.Body.String())
	}
}

// slashMemberServer is allowProbeServer with a legacy event and a legacy
// contact whose stored names hold a slash.
func slashMemberServer() *DavServer {
	h := allowProbeServer()
	h.store.Events.(*fakeEventRepo).events["1:legacy-plan"] = &store.Event{ID: 8, CalendarID: 1, UID: "legacy-plan", ResourceName: "team/plan", RawICAL: buildCalendarObject(buildVEvent("legacy-plan")), ETag: "plan-etag"}
	h.store.Contacts.(*fakeContactRepo).contacts["5:legacy-team"] = &store.Contact{ID: 9, AddressBookID: 5, UID: "legacy-team", ResourceName: "team/alice", RawVCard: buildVCard("3.0", "UID:legacy-team", "FN:Alice"), ETag: "team-etag"}
	return h
}

// RFC 9110 §10.2.1: Allow lists the methods the resource serves, so a member
// that may only be read advertises none that its name has refused.
func TestSlashMemberAllowMatchesWhatItServes(t *testing.T) {
	user := &store.User{ID: 1}
	for _, target := range []string{"/dav/calendars/1/team%2Fplan.ics", "/dav/addressbooks/5/team%2Falice.vcf", "/dav/addressbooks/Contacts/team%2Falice.vcf"} {
		t.Run(target, func(t *testing.T) {
			advertised := headerTokens(serveDirectAs(slashMemberServer(), user, http.MethodOptions, target, "", "").Header().Get("Allow"))
			for _, method := range []string{"OPTIONS", "HEAD", "GET", "PROPFIND", "REPORT"} {
				if !slices.Contains(advertised, method) {
					t.Errorf("Allow %v omits %s", advertised, method)
				}
			}
			for _, method := range allowProbeMethods {
				rr := httptest.NewRecorder()
				slashMemberServer().ServeHTTP(rr, allowProbeRequest(method, target))
				refused := rr.Code == http.StatusForbidden || rr.Code == http.StatusMethodNotAllowed
				if slices.Contains(advertised, method) == refused {
					t.Errorf("%s = %d, but Allow is %v", method, rr.Code, advertised)
				}
			}
		})
	}
}

// RFC 3253 §3.8 reports the resource each href names, so an href expands to a
// resource exactly where GET of it reads one, however its slash is spelled.
func TestExpandedSlashMemberHrefsAnswerAsGET(t *testing.T) {
	user := &store.User{ID: 1}
	for href, want := range map[string]int{
		"/dav/calendars/1/event.ics":            http.StatusOK,
		"/dav/calendars/1/team%2Fplan.ics":      http.StatusOK,
		"/dav/calendars/1/team%2fplan.ics":      http.StatusOK,
		"/dav/calendars/1/team/plan.ics":        http.StatusNotFound,
		"/dav/calendars/1/team%2Fmissing.ics":   http.StatusNotFound,
		"/dav/addressbooks/5/team%2Falice.vcf":  http.StatusOK,
		"/dav/addressbooks/5/team/alice.vcf":    http.StatusNotFound,
		"/dav/addressbooks/5/team%2Fabsent.vcf": http.StatusNotFound,
	} {
		t.Run(href, func(t *testing.T) {
			h := slashMemberServer()
			if get := serveDirectAs(h, user, http.MethodGet, href, "", ""); get.Code != want {
				t.Fatalf("GET = %d, want %d: %s", get.Code, want, get.Body.String())
			}
			member := expandedHrefMember(t, h, user, href)
			if want == http.StatusOK {
				member.assertPropstatNames(t, http.StatusOK, davQN("getetag"))
				return
			}
			member.assertResponseStatus(t, want)
		})
	}
}

// expandedHrefMember stores a dead property holding href on calendar 1 and is
// the response a DAV:expand-property of it, asking for the entity tag,
// substitutes for the href.
func expandedHrefMember(t *testing.T, h *DavServer, user *store.User, href string) davResponse {
	t.Helper()
	h.store.DeadProperties = &fakeDeadPropertyRepo{properties: map[string]map[string]store.DeadProperty{
		"/dav/calendars/1": {"urn:x\x00ref": {ResourcePath: "/dav/calendars/1", NamespaceURI: "urn:x", LocalName: "ref", InnerXML: `<D:href xmlns:D="DAV:">` + href + `</D:href>`}},
	}}
	rr := serveDirectAs(h, user, "REPORT", "/dav/calendars/1/", "0", `<D:expand-property xmlns:D="DAV:"><D:property name="ref" namespace="urn:x"><D:property name="getetag"/></D:property></D:expand-property>`)
	reference := decodeMultistatus(t, rr).responseForHref(t, "/dav/calendars/1/").assertPropStatus(t, qn("urn:x", "ref"), http.StatusOK)
	return responseFromElement(t, assertSoleChild(t, reference, davQN("response")))
}

// A name two calendars share names neither, so the one href carrying it is
// answered 404 and the rest of the report stands.
func TestExpandedAmbiguousHrefIsNotFoundAlone(t *testing.T) {
	user := &store.User{ID: 1}
	h := allowProbeServer()
	calendars := h.store.Calendars.(*fakeCalendarRepo)
	calendars.calendars[2] = &store.Calendar{ID: 2, UserID: 1, Name: "Twin"}
	calendars.calendars[3] = &store.Calendar{ID: 3, UserID: 1, Name: "Twin"}
	for _, calendar := range calendars.calendars {
		calendars.accessible = append(calendars.accessible, store.CalendarAccess{Calendar: *calendar, Editor: true})
	}
	if rr := serveDirectAs(h, user, "PROPFIND", "/dav/calendars/Twin/", "0", getetagPropfind); rr.Code != http.StatusConflict {
		t.Fatalf("PROPFIND of the shared name = %d, want 409: %s", rr.Code, rr.Body.String())
	}
	for _, href := range []string{"/dav/calendars/Twin/", "/dav/calendars/Twin/event.ics"} {
		expandedHrefMember(t, h, user, href).assertResponseStatus(t, http.StatusNotFound)
	}
}
