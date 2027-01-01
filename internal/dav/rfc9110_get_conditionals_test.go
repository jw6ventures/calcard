package dav

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
)

// RFC 9110 §13.1.1-§13.1.3 and §13.2.2 on a GET or HEAD of an object: a
// matching If-None-Match, or an If-Modified-Since no earlier than
// Last-Modified when If-None-Match is absent, answers 304 with the ETag and no
// body; a failed If-Match answers 412; and a missing resource is 404 whatever
// the conditions say (§13.2.1).
func TestRFC9110_GetAndHeadAnswerTheirConditions(t *testing.T) {
	lastModified := conditionalModified.Format(http.TimeFormat)
	for _, tc := range []struct {
		name   string
		member string
		header map[string]string
		want   int
	}{
		{name: "matching If-None-Match", member: "event", header: map[string]string{"If-None-Match": `"e1"`}, want: http.StatusNotModified},
		{name: "weak matching If-None-Match", member: "event", header: map[string]string{"If-None-Match": `W/"e1"`}, want: http.StatusNotModified},
		{name: "If-None-Match star", member: "event", header: map[string]string{"If-None-Match": "*"}, want: http.StatusNotModified},
		{name: "other If-None-Match", member: "event", header: map[string]string{"If-None-Match": `"other"`}, want: http.StatusOK},
		{name: "stale If-Match", member: "event", header: map[string]string{"If-Match": `"stale"`}, want: http.StatusPreconditionFailed},
		{name: "current If-Match", member: "event", header: map[string]string{"If-Match": `"e1"`}, want: http.StatusOK},
		{name: "If-Match star on a missing resource", member: "missing", header: map[string]string{"If-Match": "*"}, want: http.StatusNotFound},
		{name: "If-Modified-Since at Last-Modified", member: "event", header: map[string]string{"If-Modified-Since": lastModified}, want: http.StatusNotModified},
		{name: "If-Modified-Since before Last-Modified", member: "event", header: map[string]string{"If-Modified-Since": conditionalModified.Add(-time.Minute).Format(http.TimeFormat)}, want: http.StatusOK},
		{name: "If-Modified-Since beside a failing If-None-Match", member: "event", header: map[string]string{"If-Modified-Since": lastModified, "If-None-Match": `"other"`}, want: http.StatusOK},
	} {
		for _, dm := range domainMethods(http.MethodGet, http.MethodHead) {
			t.Run(dm.String()+"/"+tc.name, func(t *testing.T) {
				rr := newConditionalFixture().serve(dm.method, dm.domain.member(tc.member), "", tc.header)
				if rr.Code != tc.want {
					t.Fatalf("%s = %d, want %d: %s", dm.method, rr.Code, tc.want, rr.Body.String())
				}
				if tc.want == http.StatusNotModified && (rr.Header().Get("ETag") != `"e1"` || rr.Body.Len() != 0) {
					t.Fatalf("304 carries ETag %q and a %d-byte body, want \"e1\" and none", rr.Header().Get("ETag"), rr.Body.Len())
				}
			})
		}
	}
}

// RFC 9110 §9.3.2: HEAD answers with the headers GET does and no content.
func TestConcurrent_RFC9110_HeadMatchesGet(t *testing.T) {
	f := newConditionalFixture()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.h.ServeHTTP(w, r.WithContext(auth.WithUser(r.Context(), conditionalOwner)))
	}))
	defer server.Close()
	for _, d := range conditionalDomains {
		t.Run(d.name, func(t *testing.T) {
			get, getBody := fetch(t, http.MethodGet, server.URL+d.member("event"))
			head, headBody := fetch(t, http.MethodHead, server.URL+d.member("event"))
			if get.StatusCode != http.StatusOK || head.StatusCode != get.StatusCode {
				t.Fatalf("GET %d, HEAD %d; want 200 for both", get.StatusCode, head.StatusCode)
			}
			for _, field := range []string{"Content-Type", "ETag", "Last-Modified", "Content-Length"} {
				if head.Header.Get(field) != get.Header.Get(field) {
					t.Errorf("%s: HEAD %q, GET %q", field, head.Header.Get(field), get.Header.Get(field))
				}
			}
			if headBody != "" || getBody == "" {
				t.Errorf("HEAD body %q, GET body %d bytes; want none and some", headBody, len(getBody))
			}
		})
	}
}

func fetch(t *testing.T, method, url string) (*http.Response, string) {
	t.Helper()
	req, err := http.NewRequest(method, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp, string(body)
}

// RFC 4918 §9.4 leaves GET on a collection to the server. CalCard gives a
// calendar or address book collection no representation, so GET and HEAD of
// one answer 405 with an Allow header that omits them, where a missing
// collection is 404.
func TestRFC4918_GetOfACollectionIsNotAllowed(t *testing.T) {
	for _, target := range []string{"/dav/calendars/5/", "/dav/calendars/5", "/dav/addressbooks/6/"} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			t.Run(method+" "+target, func(t *testing.T) {
				rr := newConditionalFixture().serve(method, target, "", nil)
				if rr.Code != http.StatusMethodNotAllowed {
					t.Fatalf("%s = %d, want 405: %s", method, rr.Code, rr.Body.String())
				}
				allow := strings.Split(rr.Header().Get("Allow"), ", ")
				for _, refused := range []string{http.MethodGet, http.MethodHead} {
					if slices.Contains(allow, refused) {
						t.Errorf("Allow %q lists %s", rr.Header().Get("Allow"), refused)
					}
				}
				if !slices.Contains(allow, "PROPFIND") {
					t.Errorf("Allow %q omits PROPFIND", rr.Header().Get("Allow"))
				}
			})
		}
	}
	for _, target := range []string{"/dav/calendars/99/", "/dav/addressbooks/99/"} {
		if rr := newConditionalFixture().serve(http.MethodGet, target, "", nil); rr.Code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", target, rr.Code)
		}
	}
}
