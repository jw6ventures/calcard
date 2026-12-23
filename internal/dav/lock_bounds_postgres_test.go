package dav

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func lockBodyOwnedBy(scope, owner string) string {
	return `<?xml version="1.0" encoding="utf-8"?><d:lockinfo xmlns:d="DAV:"><d:lockscope><d:` + scope + `/></d:lockscope><d:locktype><d:write/></d:locktype><d:owner>` + owner + `</d:owner></d:lockinfo>`
}

const propfindLockDiscoveryBody = `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:prop><d:resourcetype/><d:lockdiscovery/></d:prop></d:propfind>`

// createLocks stores n locks user holds, one at each path pathOf gives.
func createLocks(t *testing.T, database *store.Store, user *store.User, n int, owner string, pathOf func(i int) string) {
	t.Helper()
	for i := range n {
		if _, err := database.Locks.Create(t.Context(), store.Lock{
			Token: fmt.Sprintf("opaquelocktoken:%d-%s", user.ID, pathOf(i)), ResourcePath: pathOf(i), UserID: user.ID,
			LockScope: "exclusive", LockType: "write", Depth: "0", OwnerInfo: owner, TimeoutSeconds: 3600, ExpiresAt: time.Now().Add(time.Hour),
		}); err != nil {
			t.Fatalf("lock %s: %v", pathOf(i), err)
		}
	}
}

// A lock owner longer than a lock stores is refused, measured as
// DAV:lockdiscovery would send it, and nothing is locked. The locks at the
// limit a resource may have leave every listing answerable.
func TestPostgres_LockOwnersAndSharedLocksAreBounded(t *testing.T) {
	f := newIdentityFixture(t)
	f.putEvent(f.calendarPath+"/member.ics", "member")
	for name, owner := range map[string]string{
		"plain":   strings.Repeat("a", maxLockOwnerOctets+1),
		"escaped": strings.Repeat("&amp;", maxLockOwnerOctets/5+1),
	} {
		if rr := f.do(f.owner, "LOCK", f.calendarPath+"/", lockBodyOwnedBy("shared", owner), "Depth", "infinity"); rr.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("%s: LOCK with an oversized owner = %d, want 413: %s", name, rr.Code, rr.Body.String())
		}
	}
	if locks, err := f.database.Locks.ListByResourcePrefix(t.Context(), f.calendarPath); err != nil || len(locks) != 0 {
		t.Fatalf("refused LOCKs left %d locks, %v", len(locks), err)
	}

	owner := strings.Repeat("a", maxLockOwnerOctets)
	granted := 0
	for {
		rr := f.do(f.owner, "LOCK", f.calendarPath+"/", lockBodyOwnedBy("shared", owner), "Depth", "infinity")
		if rr.Code == http.StatusInsufficientStorage {
			break
		}
		if rr.Code != http.StatusOK {
			t.Fatalf("shared LOCK %d = %d: %s", granted+1, rr.Code, rr.Body.String())
		}
		if granted++; granted > 100 {
			t.Fatal("shared locks on one resource are not limited")
		}
	}
	rr := f.do(f.owner, "PROPFIND", f.calendarPath+"/", propfindLockDiscoveryBody, "Depth", "1")
	locks, owners := strings.Count(rr.Body.String(), "<d:activelock>"), strings.Count(rr.Body.String(), owner)
	if rr.Code != http.StatusMultiStatus || locks != 2*granted || owners != granted {
		t.Errorf("listing = %d with %d locks and %d owners, want 207 with %d locks on the calendar and its member, and their owners on the calendar alone", rr.Code, locks, owners, 2*granted)
	}
}

// A user who may write a calendar cannot lock it so that its owner can no
// longer list it. At the default multistatus byte ceiling the owner can list
// 5,000 events; one tenth of both is listed here.
func TestPostgres_ShareesLocksLeaveALargeCalendarListable(t *testing.T) {
	const members = 5000 / 10
	f := newIdentityFixture(t)
	f.handler = NewDavServer(Options{Store: f.database, Config: multistatusLimit(defaultMaxMultistatusBytes / 10)})
	for i := range members {
		if _, err := f.database.Events.Upsert(t.Context(), store.Event{CalendarID: f.calendarID, UID: fmt.Sprintf("m%d", i), ResourceName: fmt.Sprintf("m%d", i), RawICAL: buildCalendarObject(buildVEvent(fmt.Sprintf("m%d", i))), ETag: "etag"}); err != nil {
			t.Fatal(err)
		}
	}
	f.setACL(f.calendarPath+"/", identityACE(f.shareeHref, true, "read", "write"))
	owner := strings.Repeat("a", maxLockOwnerOctets)
	granted := 0
	for f.do(f.sharee, "LOCK", f.calendarPath+"/", lockBodyOwnedBy("shared", owner), "Depth", "infinity").Code == http.StatusOK {
		granted++
	}
	if granted == 0 {
		t.Fatal("the sharee took no lock")
	}

	const allprop = `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:allprop/></d:propfind>`
	rr := f.do(f.owner, "PROPFIND", f.calendarPath+"/", allprop, "Depth", "1")
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("owner's listing under %d locks = %d, want 207: %.200s", granted, rr.Code, rr.Body.String())
	}
	if got, want := strings.Count(rr.Body.String(), "<d:activelock>"), granted*(members+1); got != want {
		t.Errorf("listing reports %d locks, want %d", got, want)
	}
}

// A user at the limit of locks one user may hold is refused another with 507,
// while other users still lock and the user's own listing is answered.
func TestPostgres_LocksOfOneUserAreBounded(t *testing.T) {
	f := newIdentityFixture(t)
	const userLimit = 1000
	createLocks(t, f.database, f.owner, userLimit, "", func(i int) string {
		return pendingCollectionPath(calendarPrefix, f.owner.ID, fmt.Sprintf("pending-%d", i))
	})
	if rr := f.do(f.owner, "LOCK", "/dav/calendars/one-more/", identityLockBody, "Depth", "0"); rr.Code != http.StatusInsufficientStorage {
		t.Errorf("LOCK past the user's limit = %d, want 507: %s", rr.Code, rr.Body.String())
	}
	if rr := f.do(f.sharee, "LOCK", "/dav/calendars/one-more/", identityLockBody, "Depth", "0"); rr.Code != http.StatusCreated {
		t.Errorf("another user's LOCK = %d, want 201: %s", rr.Code, rr.Body.String())
	}
	rr := f.do(f.owner, "PROPFIND", "/dav/calendars/", propfindLockDiscoveryBody, "Depth", "1")
	if rr.Code != http.StatusMultiStatus || strings.Count(rr.Body.String(), "/dav/calendars/pending-") < userLimit {
		t.Errorf("home listing = %d naming %d pending calendars, want 207 naming %d", rr.Code, strings.Count(rr.Body.String(), "/dav/calendars/pending-"), userLimit)
	}
}

// Deciding a write past a lock reads the lock but not its owner.
func TestPostgres_LockEnforcementReadsNoOwner(t *testing.T) {
	database, rowBytes := newDAVPostgresStoreCountingRowBytes(t)
	user, err := database.Users.UpsertOAuthUser(t.Context(), "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Locked"})
	if err != nil {
		t.Fatal(err)
	}
	collection := calendarCollectionResourcePath(cal.ID)
	h := NewDavServer(Options{Store: database})
	// Stored past the limit, as an earlier release could.
	createLocks(t, database, user, 1, strings.Repeat("a", largeMemberBody), func(int) string { return collection + "/member" })
	rowBytes.total.Store(0)
	body := buildCalendarObject(buildVEvent("member", "SUMMARY:member"))
	if rr := requestAsUser(h, user, http.MethodPut, collection+"/member.ics", body, nil); rr.Code != http.StatusLocked {
		t.Fatalf("PUT = %d, want 423: %s", rr.Code, rr.Body.String())
	}
	if rr := serveAsUser(t, h, user, http.MethodDelete, collection+"/", "", ""); rr.Code != http.StatusLocked {
		t.Fatalf("DELETE = %d, want 423: %s", rr.Code, rr.Body.String())
	}
	if got := rowBytes.total.Load(); got > unreadBodyBudget {
		t.Errorf("enforcement read %d octets, want at most %d", got, unreadBodyBudget)
	}
}

// What other users lock costs a viewer's home listing nothing: neither its
// queries nor the octets it reads change, at any depth, with the locks other
// users hold on collections still to be created and in collections the viewer
// cannot access. The viewer's own lock-null resources, and those in a calendar
// shared with them, are still listed.
func TestPostgres_HomeListingIgnoresOtherUsersLocks(t *testing.T) {
	for _, home := range []string{calendarPrefix, addressBookPrefix} {
		for _, depth := range []string{"1", "infinity"} {
			t.Run(home+" depth "+depth, func(t *testing.T) {
				countedStore, queries := newDAVPostgresStoreCountingQueries(t)
				baseQueries, loadedQueries := homeListingCost(t, countedStore, home, depth, func() { queries.reset() }, func() int64 { return int64(queries.count()) })
				if loadedQueries != baseQueries {
					t.Errorf("queries = %d with other users' locks, %d without\n%s", loadedQueries, baseQueries, queries.summary())
				}
				measuredStore, rowBytes := newDAVPostgresStoreCountingRowBytes(t)
				baseBytes, loadedBytes := homeListingCost(t, measuredStore, home, depth, func() { rowBytes.total.Store(0) }, func() int64 { return rowBytes.total.Load() })
				if loadedBytes != baseBytes {
					t.Errorf("octets read = %d with other users' locks, %d without", loadedBytes, baseBytes)
				}
			})
		}
	}
}

// homeListingCost measures a viewer's listing of home before and after
// another user takes many locks the viewer has no part in.
func homeListingCost(t *testing.T, database *store.Store, home, depth string, reset func(), cost func() int64) (before, after int64) {
	t.Helper()
	ctx := t.Context()
	users := createUsers(t, database, "user", 2)
	viewer, err := database.Users.GetByID(ctx, users[0])
	if err != nil {
		t.Fatal(err)
	}
	other, err := database.Users.GetByID(ctx, users[1])
	if err != nil {
		t.Fatal(err)
	}
	create := func(owner int64, name string) string {
		t.Helper()
		if home == calendarPrefix {
			cal, err := database.Calendars.Create(ctx, store.Calendar{UserID: owner, Name: name})
			if err != nil {
				t.Fatal(err)
			}
			return calendarCollectionResourcePath(cal.ID)
		}
		book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: owner, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		return collectionResourcePath(home, book.ID)
	}
	own, private := create(viewer.ID, "Own"), create(other.ID, "Private")
	want := []string{home + "/planned"}
	if depth == "infinity" {
		want = append(want, requestPathForCanonical(own+"/draft"))
		if home == calendarPrefix {
			shared := create(other.ID, "Shared")
			if err := database.ACLEntries.SetACL(ctx, shared, []store.ACLEntry{{ResourcePath: shared, PrincipalHref: acl.PrincipalHref(viewer.ID), IsGrant: true, Privilege: "read"}}); err != nil {
				t.Fatal(err)
			}
			createLocks(t, database, other, 1, "", func(int) string { return shared + "/theirs" })
			want = append(want, requestPathForCanonical(shared+"/theirs"))
		}
	}
	createLocks(t, database, viewer, 1, "", func(int) string { return pendingCollectionPath(home, viewer.ID, "planned") })
	createLocks(t, database, viewer, 1, "", func(int) string { return own + "/draft" })

	h := NewDavServer(Options{Store: database})
	list := func() int64 {
		t.Helper()
		reset()
		rr := serveAsUser(t, h, viewer, "PROPFIND", home+"/", `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:prop><d:resourcetype/></d:prop></d:propfind>`, depth)
		spent := cost()
		if rr.Code != http.StatusMultiStatus {
			t.Fatalf("PROPFIND = %d: %s", rr.Code, rr.Body.String())
		}
		for _, href := range want {
			if strings.Count(rr.Body.String(), "<d:href>"+href+"</d:href>") != 1 {
				t.Errorf("listing does not name %s once: %s", href, rr.Body.String())
			}
		}
		if strings.Contains(rr.Body.String(), "secret") {
			t.Errorf("listing discloses another user's lock: %s", rr.Body.String())
		}
		return spent
	}
	before = list()
	createLocks(t, database, other, 50, strings.Repeat("a", 2048), func(i int) string {
		return pendingCollectionPath(home, other.ID, fmt.Sprintf("secret-%d", i))
	})
	createLocks(t, database, other, 50, strings.Repeat("a", 2048), func(i int) string { return fmt.Sprintf("%s/secret-%d", private, i) })
	return before, list()
}

// The existence of the resources locked in one collection is read at once,
// however many there are.
func TestPostgres_LockNullListingQueriesDoNotGrowWithLocks(t *testing.T) {
	database, queries := newDAVPostgresStoreCountingQueries(t)
	user, err := database.Users.UpsertOAuthUser(t.Context(), "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(t.Context(), store.Calendar{UserID: user.ID, Name: "Locked"})
	if err != nil {
		t.Fatal(err)
	}
	collection := calendarCollectionResourcePath(cal.ID)
	h := NewDavServer(Options{Store: database})
	list := func(name string, drafts int) int {
		t.Helper()
		createLocks(t, database, user, drafts, "", func(i int) string { return fmt.Sprintf("%s/%s-%d", collection, name, i) })
		createLocks(t, database, user, drafts, "", func(i int) string {
			return pendingCollectionPath(calendarPrefix, user.ID, fmt.Sprintf("%s-%d", name, i))
		})
		queries.reset()
		if rr := serveAsUser(t, h, user, "PROPFIND", calendarPrefix+"/", propfindLockDiscoveryBody, "infinity"); rr.Code != http.StatusMultiStatus {
			t.Fatalf("PROPFIND = %d: %s", rr.Code, rr.Body.String())
		}
		return queries.count()
	}
	if few, many := list("few", 1), list("many", 40); many != few {
		t.Errorf("queries = %d with 82 locks, %d with 2\n%s", many, few, queries.summary())
	}
}
