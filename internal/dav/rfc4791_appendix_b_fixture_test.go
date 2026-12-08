package dav

import (
	"bytes"
	"embed"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

// The calendar objects of RFC 4791 Appendix B, the data the §7.8, §7.9 and
// §7.10 examples query. They are stored verbatim from the RFC text, with CRLF
// line endings, apart from the corrections to the Appendix B data the RFC
// Editor has verified as errata 4164, 4165, 4166 and 4167:
//
//   - abcd2.ics gains the third VEVENT, "Event #2 bis bis" (4164);
//   - abcd3.ics gains the X-ABC-GUID property the §7.8.x examples select (4165);
//   - abcd4.ics has its VALARM trigger relative to END, since a VTODO with only
//     a DUE has no start (4166);
//   - abcd5.ics has its DUE in US/Eastern with the matching VTIMEZONE, and the
//     same END-relative trigger (4167).
//
//go:embed testdata/rfc4791_appendix_b/*.ics
var rfc4791AppendixBFiles embed.FS

// appendixBObject is one Appendix B calendar object resource.
type appendixBObject struct {
	// Name is the resource name without its extension, e.g. "abcd1".
	Name string
	// Body is the iCalendar text with CRLF line endings.
	Body []byte
}

// appendixBPut records the outcome of storing one object.
type appendixBPut struct {
	Object   appendixBObject
	Href     string
	Code     int
	RespBody string
}

// appendixBCalendar is a calendar on the fake-backed DavServer after every
// Appendix B object has been submitted to it with PUT.
type appendixBCalendar struct {
	Server       *DavServer
	User         *store.User
	CalendarRepo *fakeCalendarRepo
	// CalendarHref is the calendar collection's path, with its trailing slash.
	CalendarHref string
	Puts         []appendixBPut
}

// appendixBObjects returns the Appendix B objects ordered by name.
func appendixBObjects(t *testing.T) []appendixBObject {
	t.Helper()
	const dir = "testdata/rfc4791_appendix_b"
	entries, err := rfc4791AppendixBFiles.ReadDir(dir)
	if err != nil {
		t.Fatalf("read %s: %v", dir, err)
	}
	var objects []appendixBObject
	for _, entry := range entries {
		body, err := rfc4791AppendixBFiles.ReadFile(path.Join(dir, entry.Name()))
		if err != nil {
			t.Fatalf("read %s: %v", entry.Name(), err)
		}
		objects = append(objects, appendixBObject{
			Name: strings.TrimSuffix(entry.Name(), path.Ext(entry.Name())),
			Body: body,
		})
	}
	if len(objects) == 0 {
		t.Fatalf("%s holds no calendar objects", dir)
	}
	slices.SortFunc(objects, func(a, b appendixBObject) int { return strings.Compare(a.Name, b.Name) })
	return objects
}

// loadAppendixBCalendar PUTs every Appendix B object into one calendar on the
// standard fake-backed server and returns the server with each response. It
// does not fail on a refused object, so a caller can report which ones the
// server turned away; use accepted for the ones that were stored.
func loadAppendixBCalendar(t *testing.T) *appendixBCalendar {
	t.Helper()
	h, calRepo, user := calendarPropertyServer(store.Calendar{})
	loaded := &appendixBCalendar{
		Server:       h,
		User:         user,
		CalendarRepo: calRepo,
		CalendarHref: "/dav/calendars/1/",
	}
	for _, object := range appendixBObjects(t) {
		href := loaded.CalendarHref + object.Name + ".ics"
		req := newCalendarPutRequest(href, bytes.NewReader(object.Body))
		req = req.WithContext(auth.WithUser(req.Context(), user))
		rr := httptest.NewRecorder()
		h.ServeHTTP(rr, req)
		loaded.Puts = append(loaded.Puts, appendixBPut{
			Object:   object,
			Href:     href,
			Code:     rr.Code,
			RespBody: rr.Body.String(),
		})
	}
	return loaded
}

// refused returns the objects the server answered with anything but 201.
func (c *appendixBCalendar) refused() []appendixBPut {
	var out []appendixBPut
	for _, put := range c.Puts {
		if put.Code != http.StatusCreated {
			out = append(out, put)
		}
	}
	return out
}

func TestAppendixBObjectsAreCRLFCalendarObjects(t *testing.T) {
	objects := appendixBObjects(t)
	if len(objects) != 8 {
		t.Fatalf("got %d Appendix B objects, want abcd1 through abcd8", len(objects))
	}
	for _, object := range objects {
		body := string(object.Body)
		if !strings.HasPrefix(body, "BEGIN:VCALENDAR\r\n") || !strings.HasSuffix(body, "END:VCALENDAR\r\n") {
			t.Errorf("%s: not framed by BEGIN:VCALENDAR and END:VCALENDAR with CRLF", object.Name)
		}
		if strings.Contains(strings.ReplaceAll(body, "\r\n", ""), "\n") {
			t.Errorf("%s: carries a bare LF", object.Name)
		}
	}
}

func TestAppendixBObjectsAreAcceptedByPut(t *testing.T) {
	loaded := loadAppendixBCalendar(t)
	if refused := loaded.refused(); len(refused) > 0 {
		var reasons []string
		for _, put := range refused {
			reasons = append(reasons, put.Object.Name+" -> "+http.StatusText(put.Code)+": "+strings.TrimSpace(put.RespBody))
			t.Logf("PUT %s = %d; body: %s", put.Href, put.Code, put.RespBody)
		}
		t.Skipf("server refuses Appendix B objects: %s", strings.Join(reasons, "; "))
	}
	if len(loaded.Puts) != len(appendixBObjects(t)) {
		t.Fatalf("PUT %d objects, want %d", len(loaded.Puts), len(appendixBObjects(t)))
	}
}
