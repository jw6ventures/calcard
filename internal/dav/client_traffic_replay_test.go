package dav

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Client traffic captures are JSONL files under the repository's testdata
// directory, one request per line, in the format internal/http/trafficcapture
// writes plus the expect_body and expect_body_match fields a capture is
// annotated with once its responses are verified.

const (
	// capturedBasicAuthPlaceholder stands in for the Basic credentials a
	// capture records.
	capturedBasicAuthPlaceholder = "${CALCARD_DAV_BASIC_AUTH}"
	// capturedBodyMatchRegex is the only expect_body_match value in use: the
	// expect_body field is then a regular expression the response body must
	// match. Without expect_body_match, expect_body is the exact body.
	capturedBodyMatchRegex = "regex"
)

// clientTrafficFiles are the captures of the Apple and DAVx5 sync clients.
var clientTrafficFiles = []string{
	"AppleClientSyncTraffic_firstrun.jsonl",
	"AppleClientSyncTraffic.jsonl",
	"DAVx5ClientSyncTraffic_firstrun.jsonl",
	"DAVx5ClientSyncTraffic.jsonl",
}

// capturedRequest is one request of a client capture with the response the
// capture recorded for it.
type capturedRequest struct {
	OffsetMS      int64             `json:"offset_ms"`
	Method        string            `json:"method"`
	Path          string            `json:"path"`
	Headers       map[string]string `json:"headers"`
	Body          string            `json:"body"`
	BodyTruncated bool              `json:"body_truncated"`
	// BodyUnread marks a request whose body neither the server nor capture
	// read to its end, so Body holds only a prefix of it, or nothing.
	BodyUnread    bool   `json:"body_unread"`
	BodyReadError string `json:"body_read_error"`
	IP            string `json:"ip"`

	ExpectStatus int `json:"expect_status"`
	// ExpectBody is nil when the capture did not annotate the response body,
	// which is distinct from an empty string asserting an empty body.
	ExpectBody *string `json:"expect_body"`
	// ExpectBodyMatch is "regex" when ExpectBody is a pattern, empty when it is
	// the exact body.
	ExpectBodyMatch string `json:"expect_body_match"`
}

// loadClientTraffic reads the named capture from the testdata directory at the
// repository root (decodeClientTraffic).
func loadClientTraffic(t *testing.T, file string) []capturedRequest {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "..", "testdata", file))
	if err != nil {
		t.Fatalf("open capture: %v", err)
	}
	defer f.Close()
	requests, err := decodeClientTraffic(f)
	if err != nil {
		t.Fatalf("%s: %v", file, err)
	}
	return requests
}

// decodeClientTraffic decodes a capture, rejecting fields the type does not
// know, so a new capture field is noticed rather than dropped.
func decodeClientTraffic(r io.Reader) ([]capturedRequest, error) {
	decoder := json.NewDecoder(r)
	decoder.DisallowUnknownFields()
	var requests []capturedRequest
	for {
		var request capturedRequest
		err := decoder.Decode(&request)
		if errors.Is(err, io.EOF) {
			return requests, nil
		}
		if err != nil {
			return nil, fmt.Errorf("request %d: %w", len(requests)+1, err)
		}
		requests = append(requests, request)
	}
}

// bodyIncomplete reports whether the capture holds less than the whole body
// the client sent: truncated to the capture limit, broken off by a read
// error, or left unread.
func (c capturedRequest) bodyIncomplete() bool {
	return c.BodyTruncated || c.BodyUnread || c.BodyReadError != ""
}

// encodeBasicCredentials returns the base64 token an HTTP Basic Authorization
// header carries for user and password.
func encodeBasicCredentials(user, password string) string {
	return base64.StdEncoding.EncodeToString([]byte(user + ":" + password))
}

// httpRequest builds the request the capture recorded, with basicCredentials
// substituted for the capture's credential placeholder. Headers other than
// Authorization are set as recorded; the capture holds one value per header.
func (c capturedRequest) httpRequest(t *testing.T, basicCredentials string) *http.Request {
	t.Helper()
	if c.bodyIncomplete() {
		t.Fatalf("%s %s: the captured body is incomplete (truncated=%v, unread=%v, read error %q); replaying its prefix as the whole body would send a different request", c.Method, c.Path, c.BodyTruncated, c.BodyUnread, c.BodyReadError)
	}
	req := httptest.NewRequest(c.Method, c.Path, strings.NewReader(c.Body))
	for name, value := range c.Headers {
		req.Header.Set(name, strings.ReplaceAll(value, capturedBasicAuthPlaceholder, basicCredentials))
	}
	return req
}

// expectedBodyPattern returns the compiled expect_body pattern, or nil when the
// capture records an exact body or none.
func (c capturedRequest) expectedBodyPattern() (*regexp.Regexp, error) {
	if c.ExpectBody == nil || c.ExpectBodyMatch != capturedBodyMatchRegex {
		return nil, nil
	}
	return regexp.Compile(*c.ExpectBody)
}

func TestClientTrafficCapturesParseAndBuildRequests(t *testing.T) {
	credentials := encodeBasicCredentials("capture-user", "capture-password")
	for _, file := range clientTrafficFiles {
		t.Run(file, func(t *testing.T) {
			requests := loadClientTraffic(t, file)
			if len(requests) == 0 {
				t.Fatal("capture holds no requests")
			}
			var previousOffset int64
			for i, captured := range requests {
				if captured.OffsetMS < previousOffset {
					t.Errorf("request %d: offset_ms %d precedes the previous request's %d", i+1, captured.OffsetMS, previousOffset)
				}
				previousOffset = captured.OffsetMS
				if captured.bodyIncomplete() {
					t.Errorf("request %d: capture is incomplete (truncated=%v, unread=%v, read error %q)", i+1, captured.BodyTruncated, captured.BodyUnread, captured.BodyReadError)
					continue
				}
				if captured.ExpectStatus < 100 || captured.ExpectStatus > 599 {
					t.Errorf("request %d: expect_status %d is not an HTTP status", i+1, captured.ExpectStatus)
				}
				if captured.ExpectBodyMatch != "" && captured.ExpectBodyMatch != capturedBodyMatchRegex {
					t.Errorf("request %d: unknown expect_body_match %q", i+1, captured.ExpectBodyMatch)
				}
				if _, err := captured.expectedBodyPattern(); err != nil {
					t.Errorf("request %d: expect_body is not a regular expression: %v", i+1, err)
				}

				req := captured.httpRequest(t, credentials)
				if req.Method != captured.Method {
					t.Errorf("request %d: method = %q, want %q", i+1, req.Method, captured.Method)
				}
				if got := req.URL.RequestURI(); got != captured.Path {
					t.Errorf("request %d: request URI = %q, want %q", i+1, got, captured.Path)
				}
				body, err := io.ReadAll(req.Body)
				if err != nil || string(body) != captured.Body {
					t.Errorf("request %d: body = %q, %v; want the captured body", i+1, body, err)
				}

				authorization := req.Header.Get("Authorization")
				switch _, recorded := captured.Headers["Authorization"]; {
				case recorded && authorization != "Basic "+credentials:
					t.Errorf("request %d: Authorization = %q, want the substituted Basic credentials", i+1, authorization)
				case !recorded && authorization != "":
					t.Errorf("request %d: Authorization = %q, want none", i+1, authorization)
				case !recorded && captured.Method != http.MethodOptions && captured.ExpectStatus != http.StatusUnauthorized:
					t.Errorf("request %d: unauthenticated %s expects %d, want 401; only OPTIONS discovery is public", i+1, captured.Method, captured.ExpectStatus)
				}
			}
		})
	}
}

// A capture that marks a body unread, as trafficcapture does for a request it
// refused before reading its body, loads, and its record is known to be
// incomplete rather than replayed with its prefix as the whole body.
func TestCapturedRequestWithAnUnreadBodyLoadsAsIncomplete(t *testing.T) {
	requests, err := decodeClientTraffic(strings.NewReader(`{"offset_ms":0,"method":"PUT","path":"/dav/calendars/1/a.ics","body_unread":true,"expect_status":503}` + "\n"))
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(requests) != 1 || !requests[0].BodyUnread || !requests[0].bodyIncomplete() {
		t.Fatalf("requests = %+v, want one marked unread and incomplete", requests)
	}
}

func TestCapturedRequestHTTPRequest(t *testing.T) {
	emptyBody := ""
	captured := capturedRequest{
		Method: http.MethodPut,
		Path:   "/dav/calendars/1/a%20b.ics?x=1",
		Headers: map[string]string{
			"Authorization": "Basic " + capturedBasicAuthPlaceholder,
			"Content-Type":  "text/calendar",
		},
		Body:       "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n",
		ExpectBody: &emptyBody,
	}

	req := captured.httpRequest(t, "dTpw")
	if req.Method != http.MethodPut || req.URL.EscapedPath() != "/dav/calendars/1/a%20b.ics" || req.URL.RawQuery != "x=1" {
		t.Fatalf("request line = %s %s", req.Method, req.URL)
	}
	if got := req.Header.Get("Authorization"); got != "Basic dTpw" {
		t.Errorf("Authorization = %q, want the placeholder replaced", got)
	}
	if got := req.Header.Get("Content-Type"); got != "text/calendar" {
		t.Errorf("Content-Type = %q", got)
	}
	var body bytes.Buffer
	if _, err := body.ReadFrom(req.Body); err != nil || body.String() != captured.Body {
		t.Errorf("body = %q, %v", body.String(), err)
	}
	if pattern, err := captured.expectedBodyPattern(); pattern != nil || err != nil {
		t.Errorf("expectedBodyPattern = %v, %v; an exact body has no pattern", pattern, err)
	}
}
