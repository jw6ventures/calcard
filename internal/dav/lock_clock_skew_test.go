package dav

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

const skewedLockToken = "opaquelocktoken:skewed"

// newSkewedLockServer serves calendar 2's event under an exclusive lock of
// user 1's, held by a lock repository whose clock, the database's, runs skew
// from this process's. The lock expires half an hour from the repository's
// now, so it is active to the repository however slowly a test runs, and with
// skew an hour behind, its ExpiresAt is already past here.
func newSkewedLockServer(skew time.Duration) (*DavServer, *fakeEventRepo, *fakeLockRepo) {
	locks := &fakeLockRepo{
		clock: func() time.Time { return time.Now().Add(skew) },
		locks: map[string]*store.Lock{skewedLockToken: {
			Token: skewedLockToken, ResourcePath: "/dav/calendars/2/event", UserID: 1, LockScope: "exclusive", LockType: "write", Depth: "0",
			TimeoutSeconds: 1800, ExpiresAt: time.Now().Add(skew + 30*time.Minute),
		}},
	}
	eventRepo := &fakeEventRepo{events: map[string]*store.Event{
		"2:event": {CalendarID: 2, UID: "event", ResourceName: "event", RawICAL: "ICAL", ETag: "current"},
	}}
	return &DavServer{store: &store.Store{
		Calendars: &fakeCalendarRepo{calendars: map[int64]*store.Calendar{2: {ID: 2, UserID: 1, Name: "Work"}}, accessible: []store.CalendarAccess{{Calendar: store.Calendar{ID: 2, UserID: 1, Name: "Work"}, Editor: true}}},
		Events:    eventRepo,
		Locks:     locks,
	}}, eventRepo, locks
}

func serveAsUser1(h *DavServer, req *http.Request) *httptest.ResponseRecorder {
	req = req.WithContext(auth.WithUser(req.Context(), &store.User{ID: 1}))
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	return rr
}

// The lock repository judges expiry by the database's clock, which stamped it.
// With this process's clock ahead of the database's, a lock the repository
// reads as active must still refuse a write without its token, and still be
// the lock its token names in an If header.
func TestLockReadAsActiveBindsDespiteApplicationClockAhead(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ifHdr string
		want  int
		kept  bool
	}{
		{name: "no token", want: http.StatusLocked, kept: true},
		{name: "its token", ifHdr: "(<" + skewedLockToken + ">)", want: http.StatusNoContent},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, eventRepo, _ := newSkewedLockServer(-time.Hour)
			req := httptest.NewRequest(http.MethodDelete, "/dav/calendars/2/event.ics", nil)
			if tc.ifHdr != "" {
				req.Header.Set("If", tc.ifHdr)
			}

			rr := serveAsUser1(h, req)

			if rr.Code != tc.want {
				t.Fatalf("DELETE answered %d, want %d: %s", rr.Code, tc.want, rr.Body.String())
			}
			if _, ok := eventRepo.events["2:event"]; ok != tc.kept {
				t.Fatalf("event kept = %v, want %v", ok, tc.kept)
			}
		})
	}
}

// A lock the repository reads as active, though its ExpiresAt is past by this
// process's clock, is refreshed by a bodyless LOCK submitting its token and
// reported in DAV:lockdiscovery.
func TestLockReadAsActiveIsRefreshedAndDiscoveredDespiteApplicationClockAhead(t *testing.T) {
	t.Run("refresh", func(t *testing.T) {
		h, _, _ := newSkewedLockServer(-time.Hour)
		req := httptest.NewRequest("LOCK", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("If", "(<"+skewedLockToken+">)")
		req.Header.Set("Timeout", "Second-600")

		rr := serveAsUser1(h, req)

		if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), skewedLockToken) {
			t.Fatalf("refresh answered %d, want 200 reporting the lock: %s", rr.Code, rr.Body.String())
		}
	})
	t.Run("lockdiscovery", func(t *testing.T) {
		h, _, _ := newSkewedLockServer(-time.Hour)
		body := `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:prop><d:lockdiscovery/></d:prop></d:propfind>`
		req := httptest.NewRequest("PROPFIND", "/dav/calendars/2/event.ics", strings.NewReader(body))
		req.Header.Set("Depth", "0")

		rr := serveAsUser1(h, req)

		if rr.Code != http.StatusMultiStatus || !strings.Contains(rr.Body.String(), "<d:activelock>") || !strings.Contains(rr.Body.String(), skewedLockToken) {
			t.Fatalf("PROPFIND answered %d, want 207 listing the lock: %s", rr.Code, rr.Body.String())
		}
	})
}

// A lock granted or refreshed through a store without a connection pool takes
// its expiry from the lock repository's clock, the one that judges it: with
// the database's clock an hour ahead of this process's, a ten-minute lock is
// still active to the repository once granted or refreshed.
func TestLockGrantedAndRefreshedByTheRepositoryClockDespiteDatabaseClockAhead(t *testing.T) {
	t.Run("create", func(t *testing.T) {
		h, _, locks := newSkewedLockServer(time.Hour)
		delete(locks.locks, skewedLockToken)
		body := `<?xml version="1.0" encoding="utf-8"?><D:lockinfo xmlns:D="DAV:"><D:lockscope><D:exclusive/></D:lockscope><D:locktype><D:write/></D:locktype></D:lockinfo>`
		req := httptest.NewRequest("LOCK", "/dav/calendars/2/event.ics", strings.NewReader(body))
		req.Header.Set("Timeout", "Second-600")

		rr := serveAsUser1(h, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("LOCK answered %d, want 200: %s", rr.Code, rr.Body.String())
		}
		token := strings.Trim(rr.Header().Get("Lock-Token"), "<>")
		if lock, _ := locks.GetByToken(context.Background(), token); lock == nil {
			t.Fatalf("the granted lock %q is already expired to the repository", token)
		}
	})
	t.Run("refresh", func(t *testing.T) {
		h, _, locks := newSkewedLockServer(time.Hour)
		req := httptest.NewRequest("LOCK", "/dav/calendars/2/event.ics", nil)
		req.Header.Set("If", "(<"+skewedLockToken+">)")
		req.Header.Set("Timeout", "Second-600")

		rr := serveAsUser1(h, req)

		if rr.Code != http.StatusOK {
			t.Fatalf("refresh answered %d, want 200: %s", rr.Code, rr.Body.String())
		}
		if lock, _ := locks.GetByToken(context.Background(), skewedLockToken); lock == nil {
			t.Fatal("the refreshed lock is already expired to the repository")
		}
	})
}

// A depth 0 lock on a collection covers its membership and not its members
// (RFC 4918 §7.5), so a PUT creating a member is checked against the
// collection's locks only once its body is read. The lock repository judges
// them as it reads them then, not as the request read them before the
// upload: a collection lock still active refuses the member with 423, and
// one that expired while the body uploaded no longer binds.
func TestPutCreatingAMemberMeetsTheCollectionLockAsItStandsAfterTheUpload(t *testing.T) {
	for _, d := range objectWriteDomains {
		for _, tc := range []struct {
			name   string
			upload time.Duration
			want   int
		}{
			{name: "lock still active", upload: 0, want: http.StatusLocked},
			{name: "lock expired during the upload", upload: 2 * time.Minute, want: http.StatusCreated},
		} {
			t.Run(d.name+"/"+tc.name, func(t *testing.T) {
				now := time.Now()
				locks := &fakeLockRepo{clock: func() time.Time { return now }, locks: map[string]*store.Lock{
					"opaquelocktoken:collection": {
						Token: "opaquelocktoken:collection", ResourcePath: d.collectionPath, UserID: 2,
						LockScope: "exclusive", LockType: "write", Depth: "0", ExpiresAt: now.Add(time.Minute),
					},
				}}
				h := objectWriteServer(locks, nil)
				req := objectWriteRequest(d, http.MethodPut, d.collectionPath+"/new"+d.extension, &store.User{ID: 1})
				req.Body = io.NopCloser(&uploadHookBody{Reader: req.Body, hook: func() { now = now.Add(tc.upload) }})
				rr := httptest.NewRecorder()
				h.ServeHTTP(rr, req)
				if rr.Code != tc.want {
					t.Fatalf("PUT of a new member = %d, want %d: %s", rr.Code, tc.want, rr.Body.String())
				}
			})
		}
	}
}
