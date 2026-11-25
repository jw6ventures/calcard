package dav

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// RFC 9110 §9.1: a method the server does not recognise is answered 501.
// RFC 9110 §15.5.6: a recognised method the resource does not support is
// answered 405 with an Allow header naming the methods it does.
func TestDavServerAnswersMethodsItDoesNotServe(t *testing.T) {
	tests := []struct {
		method     string
		wantStatus int
	}{
		{method: "FOO", wantStatus: http.StatusNotImplemented},
		{method: "propfind", wantStatus: http.StatusNotImplemented},
		{method: "SEARCH", wantStatus: http.StatusNotImplemented},
		{method: http.MethodPost, wantStatus: http.StatusMethodNotAllowed},
		{method: http.MethodPatch, wantStatus: http.StatusMethodNotAllowed},
		{method: http.MethodTrace, wantStatus: http.StatusMethodNotAllowed},
		{method: http.MethodConnect, wantStatus: http.StatusMethodNotAllowed},
	}
	for _, tc := range tests {
		t.Run(tc.method, func(t *testing.T) {
			h := NewDavServer(Options{Store: &store.Store{}})
			req := httptest.NewRequest(tc.method, "/dav/calendars/1/", strings.NewReader(""))
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != tc.wantStatus {
				t.Fatalf("%s = %d, want %d", tc.method, rr.Code, tc.wantStatus)
			}
			if tc.wantStatus != http.StatusMethodNotAllowed {
				return
			}
			allow := rr.Header().Get("Allow")
			for _, method := range []string{"OPTIONS", "PROPFIND", "REPORT"} {
				assertHeaderToken(t, rr, "Allow", method, "a 405 names the methods the resource supports; got "+allow)
			}
			assertHeaderLacksToken(t, rr, "Allow", tc.method)
		})
	}
}

func assertHeaderLacksToken(t *testing.T, rr *httptest.ResponseRecorder, header, unwanted string) {
	t.Helper()
	for _, token := range headerTokens(rr.Header().Get(header)) {
		if token == unwanted {
			t.Errorf("%s header = %q, must not carry %q", header, rr.Header().Get(header), unwanted)
		}
	}
}
