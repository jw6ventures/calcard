package dav

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

const bodylessMethodsXML = `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`

var bodylessMethods = []string{
	http.MethodGet, http.MethodHead, http.MethodDelete, http.MethodOptions, "COPY", "MOVE", "UNLOCK",
}

// bodylessMethodServer is a DAV server holding one event in calendar 1.
func bodylessMethodServer() (*DavServer, *fakeEventRepo) {
	events := &fakeEventRepo{events: map[string]*store.Event{
		"1:event": {CalendarID: 1, UID: "event", ResourceName: "event", RawICAL: buildCalendarObject(buildVEvent("event")), ETag: "e"},
	}}
	h := NewDavServer(Options{Store: &store.Store{
		Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{1: {ID: 1, UserID: 1, Name: "Cal"}}},
		Events:    events,
		Locks:     &fakeLockRepo{},
	}})
	return h, events
}

func bodylessMethodRequest(method string, body io.Reader) *http.Request {
	target := "/dav/calendars/1/event.ics"
	req := httptest.NewRequest(method, target, body)
	if method == "COPY" || method == "MOVE" {
		req.Header.Set("Destination", "https://example.com/dav/calendars/1/copy.ics")
	}
	if method == "UNLOCK" {
		req.Header.Set("Lock-Token", "<opaquelocktoken:none>")
	}
	return req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
}

// RFC 4918 §8.4: a request body the server would ignore is refused with 415
// rather than silently dropped, and the request has no effect.
func TestRFC4918_BodylessMethodsRefuseARequestBody(t *testing.T) {
	for _, method := range bodylessMethods {
		t.Run(method, func(t *testing.T) {
			h, events := bodylessMethodServer()
			req := bodylessMethodRequest(method, strings.NewReader(bodylessMethodsXML))
			req.Header.Set("Content-Type", "application/xml")
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != http.StatusUnsupportedMediaType {
				t.Fatalf("%s with a body = %d, want 415: %s", method, rr.Code, rr.Body.String())
			}
			if len(events.events) != 1 || len(events.deleted) != 0 {
				t.Fatalf("%s with a body changed the calendar: events=%v deleted=%v", method, events.events, events.deleted)
			}
		})
	}
}

// A body of unknown length, as a chunked request carries, is refused once it
// proves non-empty.
func TestRFC4918_BodylessMethodsRefuseAChunkedRequestBody(t *testing.T) {
	for _, method := range bodylessMethods {
		t.Run(method, func(t *testing.T) {
			h, _ := bodylessMethodServer()
			req := bodylessMethodRequest(method, io.NopCloser(strings.NewReader(bodylessMethodsXML)))
			req.ContentLength = -1
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code != http.StatusUnsupportedMediaType {
				t.Fatalf("%s with a chunked body = %d, want 415: %s", method, rr.Code, rr.Body.String())
			}
		})
	}
}

// Clients send these methods with no body, with Content-Length: 0 and a
// Content-Type, or chunked with no chunks; none of those carries a body.
func TestRFC4918_BodylessMethodsAcceptAnEmptyBody(t *testing.T) {
	shapes := map[string]func(*http.Request){
		"no body": func(*http.Request) {},
		"zero length with type": func(r *http.Request) {
			r.Header.Set("Content-Type", "application/xml")
			r.Header.Set("Content-Length", "0")
		},
		"chunked with no chunks": func(r *http.Request) { r.Body = io.NopCloser(strings.NewReader("")); r.ContentLength = -1 },
	}
	for _, method := range bodylessMethods {
		for name, shape := range shapes {
			t.Run(method+"/"+name, func(t *testing.T) {
				h, _ := bodylessMethodServer()
				req := bodylessMethodRequest(method, nil)
				shape(req)
				rr := httptest.NewRecorder()

				h.ServeHTTP(rr, req)

				if rr.Code == http.StatusUnsupportedMediaType {
					t.Fatalf("%s with %s = 415, want the request served", method, name)
				}
			})
		}
	}
}

// Methods that define a body keep reading it.
func TestRFC4918_BodyGateLeavesMethodsWithABodyAlone(t *testing.T) {
	for _, method := range []string{"PROPFIND", "PROPPATCH", "REPORT", "LOCK", "MKCOL", "MKCALENDAR", "ACL", http.MethodPut} {
		t.Run(method, func(t *testing.T) {
			h := NewDavServer(Options{Store: &store.Store{}})
			req := httptest.NewRequest(method, "/dav/unknown-collection", strings.NewReader(bodylessMethodsXML))
			req.Header.Set("Content-Type", "application/xml")
			req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
			rr := httptest.NewRecorder()

			h.ServeHTTP(rr, req)

			if rr.Code == http.StatusUnsupportedMediaType && method != http.MethodPut {
				t.Fatalf("%s with a body = 415, want it handled: %s", method, rr.Body.String())
			}
		})
	}
}

// The Apple and DAVx5 captures send GET and OPTIONS without a body, so the
// body gate never refuses a request those clients make, and an OPTIONS probe
// is still answered with the capture's status.
func TestClientTrafficSendsNoBodyWithBodylessMethods(t *testing.T) {
	credentials := encodeBasicCredentials("capture-user", "capture-password")
	for _, file := range clientTrafficFiles {
		for i, captured := range loadClientTraffic(t, file) {
			if _, bodyless := methodsWithoutBody[captured.Method]; !bodyless {
				continue
			}
			req := captured.httpRequest(t, credentials)
			if carries, err := requestCarriesBody(req); carries || err != nil {
				t.Errorf("%s request %d: %s %s carries a body the gate would refuse (%v)", file, i+1, captured.Method, captured.Path, err)
			}
			if captured.Method != http.MethodOptions {
				continue
			}
			rr := httptest.NewRecorder()
			NewDavServer(Options{Store: &store.Store{}}).ServeHTTP(rr, req)
			if rr.Code != captured.ExpectStatus {
				t.Errorf("%s request %d: OPTIONS %s = %d, captured %d", file, i+1, captured.Path, rr.Code, captured.ExpectStatus)
			}
		}
	}
}
