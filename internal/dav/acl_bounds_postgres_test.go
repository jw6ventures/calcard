package dav

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
)

func aclDocument(aces ...string) string {
	return `<?xml version="1.0" encoding="utf-8"?><d:acl xmlns:d="DAV:">` + strings.Join(aces, "") + `</d:acl>`
}

const propfindACLBody = `<?xml version="1.0" encoding="utf-8"?><d:propfind xmlns:d="DAV:"><d:prop><d:acl/></d:prop></d:propfind>`

// createUsers creates n users and returns their IDs.
func createUsers(t *testing.T, database *store.Store, prefix string, n int) []int64 {
	t.Helper()
	ids := make([]int64, n)
	for i := range ids {
		name := prefix + strconv.Itoa(i)
		user, err := database.Users.UpsertOAuthUser(t.Context(), name, name+"@example.test", name, name)
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = user.ID
	}
	return ids
}

// distinctEntries are n entries of n different principals, for ACLs whose size
// alone matters.
func distinctEntries(resourcePath string, n int) []store.ACLEntry {
	entries := make([]store.ACLEntry, n)
	for i := range entries {
		entries[i] = store.ACLEntry{ResourcePath: resourcePath, PrincipalHref: acl.PrincipalHref(int64(1_000_000 + i)), IsGrant: true, Privilege: "read", Position: i}
	}
	return entries
}

// An ACL past the entry limit is refused as RFC 3744 §8.1.1 names it, and the
// stored ACL stays as it was. One at the limit is stored.
func TestPostgres_ACLPastTheEntryLimitChangesNothing(t *testing.T) {
	f := newIdentityFixture(t)
	f.setACL(f.calendarPath+"/", identityACE(f.shareeHref, true, "read"))
	before, _ := f.state(f.calendarPath)

	privileges := []string{"read", "write", "write-content", "write-properties", "read-acl", "read-current-user-privilege-set", "write-acl", "unlock", "bind", "unbind"}
	var aces []string
	for _, id := range createUsers(t, f.database, "limit", maxACLEntries/len(privileges)) {
		aces = append(aces, identityACE(acl.PrincipalHref(id), true, privileges...))
	}
	over := aclDocument(append(slices.Clone(aces), identityACE(f.shareeHref, true, "read"))...)
	rr := f.do(f.owner, "ACL", f.calendarPath+"/", over)
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), "limited-number-of-aces") {
		t.Fatalf("ACL of %d entries = %d, want 403 limited-number-of-aces: %.300s", maxACLEntries+1, rr.Code, rr.Body.String())
	}
	if after, _ := f.state(f.calendarPath); !slices.Equal(after, before) {
		t.Fatalf("refused ACL left %v, want %v", after, before)
	}
	f.setACL(f.calendarPath+"/", aces...)
	if after, _ := f.state(f.calendarPath); len(after) != maxACLEntries {
		t.Fatalf("ACL at the limit stored %d entries, want %d", len(after), maxACLEntries)
	}
}

// Entries equal but for their position are stored once, where the first of
// them stood, so what the ACL decides does not change: past maxACLEntries of
// them too, since only distinct entries count.
func TestPostgres_RepeatedACLEntriesAreStoredOnce(t *testing.T) {
	f := newIdentityFixture(t)
	repeated := identityACE(f.shareeHref, true, "read", "read")
	aces := []string{identityACE(f.shareeHref, false, "write")}
	for range maxACLEntries + 1 {
		aces = append(aces, repeated)
	}
	aces = append(aces, identityACE(f.shareeHref, true, "write"), identityACE(f.shareeHref, false, "write"))
	f.setACL(f.calendarPath+"/", aces...)

	got, _ := f.state(f.calendarPath)
	want := []string{f.shareeHref + " false write", f.shareeHref + " true read", f.shareeHref + " true write"}
	if !slices.Equal(got, want) {
		t.Fatalf("stored ACL = %v, want %v", got, want)
	}
}

// An element whose namespace prefix is not declared makes the body malformed
// (Namespaces in XML §5), as does declaring a prefix empty. It is refused and
// the stored ACL stays; it is not skipped as an extension, which would replace
// the ACL with an empty one. An element of a declared foreign namespace, or of
// none, is still ignored.
func TestPostgres_ACLWithAnUndeclaredPrefixChangesNothing(t *testing.T) {
	f := newIdentityFixture(t)
	f.setACL(f.calendarPath+"/", identityACE(f.shareeHref, true, "read"), identityACE(f.strangerHref, false, "write"))
	before, _ := f.state(f.calendarPath)

	principal := `<D:principal><D:href>` + f.shareeHref + `</D:href></D:principal>`
	kept := `<D:ace>` + principal + `<D:grant><D:privilege><D:read/></D:privilege></D:grant></D:ace>`
	unbound := func(ace string) string {
		return strings.Replace(strings.ReplaceAll(ace, "d:", "D:"), "<D:ace>", `<D:ace xmlns:D="">`, 1)
	}
	for _, tc := range []struct{ name, body string }{
		{"grant ACE", `<D:acl xmlns:D="DAV:">` + strings.ReplaceAll(identityACE(f.shareeHref, true, "read"), "d:", "x:") + `</D:acl>`},
		{"deny ACE", `<D:acl xmlns:D="DAV:">` + strings.ReplaceAll(identityACE(f.shareeHref, false, "read"), "d:", "x:") + `</D:acl>`},
		{"beside a valid ACE", `<D:acl xmlns:D="DAV:">` + kept + `<x:ace/></D:acl>`},
		{"grant in an ACE", `<D:acl xmlns:D="DAV:"><D:ace>` + principal + `<D:grant><D:privilege><D:read/></D:privilege></D:grant><x:deny/></D:ace></D:acl>`},
		{"declared on a sibling only", `<D:acl xmlns:D="DAV:"><y:hint xmlns:y="urn:y"/><y:ace/></D:acl>`},
		// The namespace name the prefix would be mistaken for is in use.
		{"spelled as another prefix's namespace", `<D:acl xmlns:D="DAV:" xmlns:y="x"><x:ace/></D:acl>`},
		{"attribute", `<D:acl xmlns:D="DAV:" x:hint="1">` + kept + `</D:acl>`},
		{"two colons", `<D:acl xmlns:D="DAV:"><D:x:ace/></D:acl>`},
		// A prefix cannot be unbound: the declaration itself is malformed.
		{"grant ACE unbinding its prefix", `<D:acl xmlns:D="DAV:">` + unbound(identityACE(f.shareeHref, true, "read")) + `</D:acl>`},
		{"deny ACE unbinding its prefix", `<D:acl xmlns:D="DAV:">` + unbound(identityACE(f.strangerHref, false, "write")) + `</D:acl>`},
		{"unbinding ACE beside a valid one", `<D:acl xmlns:D="DAV:">` + kept + unbound(identityACE(f.strangerHref, false, "write")) + `</D:acl>`},
		{"unbinding deny in a valid ACE", `<D:acl xmlns:D="DAV:"><D:ace>` + principal + `<D:grant><D:privilege><D:read/></D:privilege></D:grant><D:deny xmlns:D=""/></D:ace></D:acl>`},
		{"unbinding a prefix nothing uses", `<D:acl xmlns:D="DAV:">` + kept + `<y:hint xmlns:y="urn:y" xmlns:x=""/></D:acl>`},
	} {
		if rr := f.do(f.owner, "ACL", f.calendarPath+"/", tc.body); rr.Code != http.StatusBadRequest {
			t.Errorf("%s: ACL = %d, want 400: %s", tc.name, rr.Code, rr.Body.String())
		}
		if after, _ := f.state(f.calendarPath); !slices.Equal(after, before) {
			t.Fatalf("%s: stored ACL = %v, want %v", tc.name, after, before)
		}
	}
	for _, tc := range []struct{ name, body string }{
		{"declared extension", `<D:acl xmlns:D="DAV:" xmlns:x="urn:x" x:hint="1"><x:hint/>` + kept + `</D:acl>`},
		{"prefix bound to another namespace below", `<D:acl xmlns:D="DAV:"><D:hint xmlns:D="urn:x"/>` + kept + `</D:acl>`},
		{"default namespace reset below", `<D:acl xmlns:D="DAV:" xmlns="urn:x"><hint><hint xmlns=""/></hint>` + kept + `</D:acl>`},
	} {
		f.setACL(f.calendarPath+"/", identityACE(f.strangerHref, false, "write"))
		if rr := f.do(f.owner, "ACL", f.calendarPath+"/", tc.body); rr.Code != http.StatusOK {
			t.Errorf("%s: ACL = %d, want 200: %s", tc.name, rr.Code, rr.Body.String())
		}
		if after, _ := f.state(f.calendarPath); !slices.Equal(after, []string{f.shareeHref + " true read"}) {
			t.Errorf("%s: stored ACL = %v, want the valid ACE alone", tc.name, after)
		}
	}
}

// A listing of DAV:acl over a collection with an ACL of the largest size
// encodes the inherited ACEs once for all its members: beside the answer
// itself it builds no ACE tree per member, and each member still lists every
// ACE with the collection it is inherited from.
func TestPostgres_InheritedACLListingStaysWithinItsMemoryBudget(t *testing.T) {
	const members, aces = 100, maxACLEntries
	f := newIdentityFixture(t)
	for i := range members {
		f.putEvent(fmt.Sprintf("%s/m%d.ics", f.calendarPath, i), fmt.Sprintf("m%d", i))
	}
	if err := f.database.ACLEntries.SetACL(t.Context(), f.calendarPath, distinctEntries(f.calendarPath, aces)); err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	rr := f.do(f.owner, "PROPFIND", f.calendarPath+"/", propfindACLBody, "Depth", "1")
	runtime.ReadMemStats(&after)
	if rr.Code != http.StatusMultiStatus {
		t.Fatalf("PROPFIND = %d: %.300s", rr.Code, rr.Body.String())
	}
	inherited := "<d:inherited><d:href>" + f.calendarPath + "/</d:href></d:inherited>"
	if got := strings.Count(rr.Body.String(), inherited); got != members*aces {
		t.Errorf("answer lists %d inherited ACEs, want %d", got, members*aces)
	}
	// An ACE tree per member allocates several objects for each ACE it holds.
	// Objects are counted, not octets, because the race detector inflates the
	// octets of the buffers the answer is written through.
	if allocated := after.Mallocs - before.Mallocs; allocated > members*aces {
		t.Errorf("PROPFIND made %d allocations listing %d ACEs on each of %d members, want at most one per listed ACE", allocated, aces, members)
	}
}

// multistatusLimit is a configuration with the multistatus byte ceiling set.
func multistatusLimit(maxBytes int) *config.Config {
	cfg := &config.Config{}
	cfg.DAV.MaxMultistatusBytes = maxBytes
	return cfg
}

// leadingReadRecorder records the most entries a read of members' ACLs
// returned.
type leadingReadRecorder struct {
	store.ACLRepository
	reads, most int
}

func (r *leadingReadRecorder) ListByLeadingResources(ctx context.Context, paths []string, maxEntries int) (store.LeadingACLEntries, error) {
	leading, err := r.ACLRepository.ListByLeadingResources(ctx, paths, maxEntries)
	r.reads++
	r.most = max(r.most, len(leading.Entries))
	return leading, err
}

// Members that each store an ACL at the entry limit are read a bounded number
// of entries at a time, for the owner and a sharee, by PROPFIND and REPORT.
// An answer they fit lists every entry. One they do not is refused without
// reading, or building, the ACLs of the members past the byte ceiling.
func TestPostgres_MembersOwnLargeACLsAreReadAndBuiltInBounds(t *testing.T) {
	const members, aces = 60, maxACLEntries
	f := newIdentityFixture(t)
	grants := []store.ACLEntry{
		{ResourcePath: f.calendarPath, PrincipalHref: f.shareeHref, IsGrant: true, Privilege: "read"},
		{ResourcePath: f.calendarPath, PrincipalHref: f.shareeHref, IsGrant: true, Privilege: "read-acl"},
	}
	if err := f.database.ACLEntries.SetACL(t.Context(), f.calendarPath, grants); err != nil {
		t.Fatal(err)
	}
	for i := range members {
		name := fmt.Sprintf("m%d", i)
		f.putEvent(f.calendarPath+"/"+name+".ics", name)
		if err := f.database.ACLEntries.SetACL(t.Context(), f.calendarPath+"/"+name, distinctEntries(f.calendarPath+"/"+name, aces)); err != nil {
			t.Fatal(err)
		}
	}
	const query = `<?xml version="1.0" encoding="utf-8"?><c:calendar-query xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav"><d:prop><d:acl/></d:prop><c:filter><c:comp-filter name="VCALENDAR"/></c:filter></c:calendar-query>`

	for _, tc := range []struct {
		name, method, body string
		user               *store.User
	}{
		{"owner PROPFIND", "PROPFIND", propfindACLBody, f.owner},
		{"sharee PROPFIND", "PROPFIND", propfindACLBody, f.sharee},
		{"owner REPORT", "REPORT", query, f.owner},
		{"sharee REPORT", "REPORT", query, f.sharee},
	} {
		t.Run(tc.name, func(t *testing.T) {
			list := func(maxBytes int) (*httptest.ResponseRecorder, *leadingReadRecorder, uint64) {
				counted := *f.database
				reads := &leadingReadRecorder{ACLRepository: f.database.ACLEntries}
				counted.ACLEntries = reads
				f.handler = NewDavServer(Options{Store: &counted, Config: multistatusLimit(maxBytes)})
				var before, after runtime.MemStats
				runtime.ReadMemStats(&before)
				rr := f.do(tc.user, tc.method, f.calendarPath+"/", tc.body, "Depth", "1")
				runtime.ReadMemStats(&after)
				return rr, reads, after.Mallocs - before.Mallocs
			}
			rr, reads, whole := list(defaultMaxMultistatusBytes)
			if rr.Code != http.StatusMultiStatus {
				t.Fatalf("listing = %d: %.300s", rr.Code, rr.Body.String())
			}
			if got := strings.Count(rr.Body.String(), "/dav/principals/1000"); got != members*aces {
				t.Errorf("listing names %d entries, want %d", got, members*aces)
			}
			if reads.most > maxACLEntriesPerRead || reads.reads < 2 {
				t.Errorf("%d reads of at most %d entries, want several of at most %d", reads.reads, reads.most, maxACLEntriesPerRead)
			}
			// A ceiling two members' ACLs pass.
			rr, _, refused := list(300 << 10)
			if rr.Code != http.StatusInsufficientStorage {
				t.Errorf("listing past the ceiling = %d, want 507: %.300s", rr.Code, rr.Body.String())
			}
			// Deciding the sharee's reads takes every member's ACL.
			if refused > whole*2/3 {
				t.Errorf("refused listing made %d allocations, the whole one %d", refused, whole)
			}
		})
	}
}

// Setting an ACL, and reporting the principals one names, cost the same
// queries however many ACEs and principals it has.
func TestPostgres_ACLQueriesDoNotGrowWithEntriesOrPrincipals(t *testing.T) {
	database, queries := newDAVPostgresStoreCountingQueries(t)
	owner, err := database.Users.UpsertOAuthUser(t.Context(), "owner", "owner@example.test", "Owner", "Owner")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := database.Calendars.Create(t.Context(), store.Calendar{UserID: owner.ID, Name: "Shared"})
	if err != nil {
		t.Fatal(err)
	}
	h := NewDavServer(Options{Store: database})
	target := calendarCollectionResourcePath(cal.ID) + "/"
	principals := createUsers(t, database, "p", 40)

	const report = `<?xml version="1.0" encoding="utf-8"?><d:acl-principal-prop-set xmlns:d="DAV:"><d:prop><d:displayname/></d:prop></d:acl-principal-prop-set>`
	measure := func(n int) (set, reported int, summary string) {
		var aces []string
		for _, id := range principals[:n] {
			aces = append(aces, identityACE(acl.PrincipalHref(id), true, "read", "write"))
		}
		queries.reset()
		if rr := serveAsUser(t, h, owner, "ACL", target, aclDocument(aces...), ""); rr.Code != http.StatusOK {
			t.Fatalf("ACL of %d principals = %d: %s", n, rr.Code, rr.Body.String())
		}
		set, summary = queries.count(), queries.summary()
		queries.reset()
		if rr := serveAsUser(t, h, owner, "REPORT", target, report, "0"); rr.Code != http.StatusMultiStatus || strings.Count(rr.Body.String(), "<d:response>") < n {
			t.Fatalf("REPORT of %d principals = %d: %s", n, rr.Code, rr.Body.String())
		}
		return set, queries.count(), summary + queries.summary()
	}
	smallSet, smallReport, _ := measure(2)
	largeSet, largeReport, summary := measure(len(principals))
	if largeSet != smallSet || largeReport != smallReport {
		t.Errorf("queries with 2 principals: ACL %d, REPORT %d; with %d: ACL %d, REPORT %d; want no growth\n%s",
			smallSet, smallReport, len(principals), largeSet, largeReport, summary)
	}
}

// bodyHook is a request body that runs hook once, before its first byte is
// read.
type bodyHook struct {
	io.Reader
	hook func()
}

func (b *bodyHook) Read(p []byte) (int, error) {
	if b.hook != nil {
		b.hook()
		b.hook = nil
	}
	return b.Reader.Read(p)
}

// A principal's DAV:write-acl grant that is withdrawn while the grantee's ACL
// request still sends its body no longer authorizes that request: the
// revocation stands.
func TestPostgres_PrincipalACLRevokedDuringTheBodyReadStaysRevoked(t *testing.T) {
	f := newIdentityFixture(t)
	principal := acl.PrincipalHref(f.owner.ID)
	f.setACL(principal, identityACE(f.shareeHref, true, "read", "write-acl"))

	revoked := false
	req := httptest.NewRequest("ACL", principal, &bodyHook{
		Reader: strings.NewReader(aclDocument(identityACE(f.shareeHref, true, "all"))),
		hook: func() {
			f.setACL(principal, identityACE(f.shareeHref, true, "read"))
			revoked = true
		},
	})
	rr := httptest.NewRecorder()
	f.handler.ServeHTTP(rr, req.WithContext(auth.WithUser(req.Context(), f.sharee)))
	if !revoked {
		t.Fatal("the grant was never revoked")
	}
	if rr.Code != http.StatusForbidden {
		t.Errorf("ACL after the revocation = %d, want 403: %s", rr.Code, rr.Body.String())
	}
	if aces, _ := f.state(cleanDAVPath(principal)); !slices.Equal(aces, []string{f.shareeHref + " true read"}) {
		t.Errorf("principal ACL = %v, want the revoked one", aces)
	}
}

// A path below the principal collection that is not exactly a principal's own
// URL names nothing, and an ACL request there stores nothing.
func TestPostgres_ACLOnAnInvalidPrincipalPathIsNotFound(t *testing.T) {
	f := newIdentityFixture(t)
	id := strconv.FormatInt(f.owner.ID, 10)
	for _, segment := range []string{"0" + id, "+" + id, "%20" + id, id + "%20", "-" + id, "nobody", id + "/extra", "0", "99999999999999999999"} {
		target := principalPrefix + "/" + segment + "/"
		if rr := f.do(f.owner, "ACL", target, aclDocument(identityACE(f.shareeHref, true, "read"))); rr.Code != http.StatusNotFound {
			t.Errorf("ACL %s = %d, want 404: %s", target, rr.Code, rr.Body.String())
		}
		if aces, _ := f.state(normalizeDAVHref(target)); len(aces) != 0 {
			t.Errorf("ACL %s stored %v", target, aces)
		}
	}
}

// Two calendars whose names differ only in surrounding white space, as
// releases before names were trimmed could store them, are each authorized by
// their own ACL: owning "Team" gives nothing on the "Team " another user
// shares to be read.
func TestPostgres_PaddedCalendarNameIsAuthorizedByItsOwnACL(t *testing.T) {
	f := newIdentityFixture(t)
	victim, err := f.database.Calendars.Create(t.Context(), store.Calendar{UserID: f.owner.ID, Name: "Team "})
	if err != nil {
		t.Fatal(err)
	}
	if victim.Name != "Team " {
		t.Fatalf("stored name = %q, want it padded", victim.Name)
	}
	if _, err := f.database.Calendars.Create(t.Context(), store.Calendar{UserID: f.sharee.ID, Name: "Team"}); err != nil {
		t.Fatal(err)
	}
	victimPath := calendarCollectionResourcePath(victim.ID)
	f.setACL(victimPath+"/", identityACE(f.shareeHref, true, "read"))
	before, _ := f.state(victimPath)

	rename := `<?xml version="1.0" encoding="utf-8"?><d:propertyupdate xmlns:d="DAV:"><d:set><d:prop><d:displayname>Taken</d:displayname></d:prop></d:set></d:propertyupdate>`
	put := buildCalendarObject(buildVEvent("intruder", "SUMMARY:intruder"))
	for _, attempt := range []struct {
		method, target, body string
		want                 int
	}{
		{"PROPPATCH", "/dav/calendars/Team%20/", rename, http.StatusForbidden},
		{"ACL", "/dav/calendars/Team%20/", aclDocument(identityACE(f.shareeHref, true, "all")), http.StatusForbidden},
		// Only its owner's DELETE finds a calendar.
		{"DELETE", "/dav/calendars/Team%20/", "", http.StatusNotFound},
		{"PUT", "/dav/calendars/Team%20/intruder.ics", put, http.StatusForbidden},
		{"LOCK", "/dav/calendars/Team%20/", identityLockBody, http.StatusForbidden},
	} {
		if rr := f.do(f.sharee, attempt.method, attempt.target, attempt.body); rr.Code != attempt.want {
			t.Errorf("%s %s = %d, want %d: %s", attempt.method, attempt.target, rr.Code, attempt.want, rr.Body.String())
		}
	}
	stored, err := f.database.Calendars.GetByID(t.Context(), victim.ID)
	if err != nil || stored == nil || stored.Name != "Team " {
		t.Fatalf("victim calendar = %+v, %v; want it named %q", stored, err, "Team ")
	}
	if after, _ := f.state(victimPath); !slices.Equal(after, before) {
		t.Errorf("victim ACL = %v, want %v", after, before)
	}
	if rr := f.do(f.sharee, "PROPFIND", "/dav/calendars/Team%20/", "", "Depth", "0"); rr.Code != http.StatusMultiStatus {
		t.Errorf("PROPFIND of the shared calendar = %d, want 207: %s", rr.Code, rr.Body.String())
	}
}

// A name written with surrounding white space whose trimmed name a collection
// already takes is neither that collection nor one that can be created: every
// method says so, whichever home the collection is in, and nothing is locked.
func TestPostgres_PaddedNameOfAnExistingCollectionCannotBeLockedOrCreated(t *testing.T) {
	for _, tc := range []struct {
		home, create string
		created      int
	}{
		{addressBookPrefix, "MKCOL", http.StatusMethodNotAllowed},
		{calendarPrefix, "MKCALENDAR", http.StatusConflict},
	} {
		t.Run(tc.create, func(t *testing.T) {
			f := newIdentityFixture(t)
			if rr := f.do(f.owner, tc.create, tc.home+"/Team/", ""); rr.Code != http.StatusCreated {
				t.Fatalf("%s = %d: %s", tc.create, rr.Code, rr.Body.String())
			}
			for _, padded := range []string{"Team%20", "%20Team"} {
				target := tc.home + "/" + padded + "/"
				if rr := f.do(f.owner, "LOCK", target, identityLockBody, "Depth", "0"); rr.Code != http.StatusNotFound {
					t.Errorf("LOCK %s = %d, want 404: %s", target, rr.Code, rr.Body.String())
				}
				if rr := f.do(f.owner, tc.create, target, ""); rr.Code != tc.created {
					t.Errorf("%s %s = %d, want %d: %s", tc.create, target, rr.Code, tc.created, rr.Body.String())
				}
				if allow := f.do(f.owner, http.MethodOptions, target, "").Header().Get("Allow"); strings.Contains(allow, "MKCOL") {
					t.Errorf("OPTIONS %s allows %s, want no MKCOL", target, allow)
				}
			}
			if locks, err := f.database.Locks.ListByResourcePrefix(t.Context(), tc.home); err != nil || len(locks) != 0 {
				t.Errorf("refused LOCKs left %d locks, %v", len(locks), err)
			}
			// Another user, to whom the name is free, still locks and takes it.
			target := tc.home + "/Team%20/"
			if tc.home == addressBookPrefix {
				if allow := f.do(f.stranger, http.MethodOptions, target, "").Header().Get("Allow"); !strings.Contains(allow, "MKCOL") {
					t.Errorf("OPTIONS where the name is free allows %s, want MKCOL", allow)
				}
			}
			if rr := f.do(f.stranger, "LOCK", target, identityLockBody, "Depth", "0"); rr.Code != http.StatusCreated {
				t.Errorf("LOCK where the name is free = %d, want 201: %s", rr.Code, rr.Body.String())
			}
		})
	}
}
