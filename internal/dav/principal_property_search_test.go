package dav

import (
	"cmp"
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/store"
)

// principalSearchUserRepo lists its users in ListActive's order: by display
// name, the full name or else the email, then by email.
type principalSearchUserRepo struct {
	users []store.User
	// unnarrowed makes ListActiveContaining list every user, as a search
	// reading the whole directory did.
	unnarrowed bool
}

func newPrincipalSearchUserRepo(users ...store.User) *principalSearchUserRepo {
	sorted := slices.Clone(users)
	slices.SortStableFunc(sorted, func(a, b store.User) int {
		return cmp.Or(cmp.Compare(cmp.Or(a.FullName, a.PrimaryEmail), cmp.Or(b.FullName, b.PrimaryEmail)), cmp.Compare(a.PrimaryEmail, b.PrimaryEmail))
	})
	return &principalSearchUserRepo{users: sorted}
}

func (r *principalSearchUserRepo) UpsertOAuthUser(context.Context, string, string, string, string) (*store.User, error) {
	return nil, nil
}

func (r *principalSearchUserRepo) GetByID(_ context.Context, id int64) (*store.User, error) {
	for _, user := range r.users {
		if user.ID == id {
			return &user, nil
		}
	}
	return nil, nil
}

func (r *principalSearchUserRepo) GetByEmail(_ context.Context, email string) (*store.User, error) {
	for _, user := range r.users {
		if user.PrimaryEmail == email {
			return &user, nil
		}
	}
	return nil, nil
}

func (r *principalSearchUserRepo) ListActive(context.Context) ([]store.User, error) {
	return slices.Clone(r.users), nil
}

func (r *principalSearchUserRepo) ListByIDs(_ context.Context, ids []int64) ([]store.User, error) {
	return slices.DeleteFunc(slices.Clone(r.users), func(user store.User) bool { return !slices.Contains(ids, user.ID) }), nil
}

func (r *principalSearchUserRepo) ListActiveContaining(_ context.Context, search store.ActiveUserSearch) ([]store.User, error) {
	if r.unnarrowed {
		return slices.Clone(r.users), nil
	}
	return activeUsersContaining(r.users, search)
}

// activeUsersContaining is UserRepository.ListActiveContaining over users
// listed in ListActive's order, as its contract states it.
func activeUsersContaining(users []store.User, search store.ActiveUserSearch) ([]store.User, error) {
	for _, term := range slices.Concat(search.DisplayName, search.Email, search.MailtoEmail) {
		if strings.ToLower(term) != term || strings.IndexFunc(term, func(r rune) bool { return r == 0 || r >= utf8.RuneSelf }) >= 0 {
			return nil, fmt.Errorf("user search term %q is not lowercase ASCII without NUL", term)
		}
	}
	holds := func(terms []string, texts ...string) bool {
		for _, text := range texts {
			for _, term := range terms {
				if strings.Contains(strings.ToLower(text), term) {
					return true
				}
			}
		}
		return false
	}
	var result []store.User
	for _, user := range users {
		if holds(search.DisplayName, user.FullName, user.PrimaryEmail, fmt.Sprintf("Principal %d", user.ID)) ||
			holds(search.Email, user.PrimaryEmail) || holds(search.MailtoEmail, "mailto:"+user.PrimaryEmail) {
			result = append(result, user)
		}
	}
	return result, nil
}

func (r *principalSearchUserRepo) MarkOnboardingComplete(context.Context, int64) error { return nil }

func (r *principalSearchUserRepo) SetWeekStart(context.Context, int64, time.Weekday) error {
	return nil
}

// principalHrefsInListOrder is the hrefs of the principals ids names, in the
// order ListActive lists them.
func (r *principalSearchUserRepo) principalHrefsInListOrder(ids ...int64) []string {
	hrefs := []string{}
	for _, user := range r.users {
		if slices.Contains(ids, user.ID) {
			hrefs = append(hrefs, fmt.Sprintf("/dav/principals/%d/", user.ID))
		}
	}
	return hrefs
}

type principalSearchTerm struct {
	props string
	match string
}

const (
	searchDisplayName = `<d:displayname/>`
	searchEmail       = `<cs:email-address-set/>`
	searchAddress     = `<c:calendar-user-address-set/>`
	searchETag        = `<d:getetag/>`
)

// principalSearchRequestBody is a principal-property-search of searches under test
// ("" leaves the attribute out), asking for prop ("" asks for none).
func principalSearchRequestBody(test, prop string, searches ...principalSearchTerm) string {
	var body strings.Builder
	body.WriteString(`<d:principal-property-search xmlns:d="DAV:" xmlns:c="urn:ietf:params:xml:ns:caldav" xmlns:cs="http://calendarserver.org/ns/"`)
	if test != "" {
		fmt.Fprintf(&body, ` test="%s"`, test)
	}
	body.WriteString(`>`)
	for _, search := range searches {
		fmt.Fprintf(&body, `<d:property-search><d:prop>%s</d:prop><d:match>`, search.props)
		_ = xml.EscapeText(&body, []byte(search.match))
		body.WriteString(`</d:match></d:property-search>`)
	}
	if prop != "" {
		fmt.Fprintf(&body, `<d:prop>%s</d:prop>`, prop)
	}
	body.WriteString(`</d:principal-property-search>`)
	return body.String()
}

func principalReadGrant(id int64, principal string, position int) store.ACLEntry {
	return store.ACLEntry{ResourcePath: fmt.Sprintf("/dav/principals/%d", id), PrincipalHref: principal, IsGrant: true, Privilege: "read", Position: position}
}

func principalReadDeny(id int64, principal string, position int) store.ACLEntry {
	entry := principalReadGrant(id, principal, position)
	entry.IsGrant = false
	return entry
}

func searchPrincipalsAs(t *testing.T, h *DavServer, requester *store.User, body string) []string {
	t.Helper()
	rr := serveDirectAs(h, requester, "REPORT", "/dav/principals/", "", body)
	return decodeMultistatus(t, rr).hrefs()
}

// TestPrincipalPropertySearchAnswersOverReadablePrincipals pins which matching
// principals the requester may read, across the ACL forms a principal's own
// entries can take, and that the ACL of every match is read at once.
func TestPrincipalPropertySearchAnswersOverReadablePrincipals(t *testing.T) {
	requester := store.User{ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner"}
	users := newPrincipalSearchUserRepo(
		requester,
		store.User{ID: 2, PrimaryEmail: "granted@example.com", FullName: "Granted"},
		store.User{ID: 3, PrimaryEmail: "denied@example.com", FullName: "Denied First"},
		store.User{ID: 4, PrimaryEmail: "granted-first@example.com", FullName: "Granted First"},
		store.User{ID: 5, PrimaryEmail: "authenticated@example.com", FullName: "Authenticated"},
		store.User{ID: 6, PrimaryEmail: "other@example.com", FullName: "Granted Another"},
		store.User{ID: 7, PrimaryEmail: "all@example.com", FullName: "All"},
		store.User{ID: 8, PrimaryEmail: "bare@example.com", FullName: "Bare Href"},
		store.User{ID: 9, PrimaryEmail: "write@example.com", FullName: "Write Only"},
		store.User{ID: 10, PrimaryEmail: "silent@example.com", FullName: "No Entries"},
	)
	tests := []struct {
		name    string
		entries []store.ACLEntry
		want    []int64
	}{
		{name: "requester alone", want: []int64{1}},
		{
			name: "entries at each principal",
			entries: []store.ACLEntry{
				principalReadGrant(2, "/dav/principals/1/", 0),
				principalReadDeny(3, "/dav/principals/1/", 0),
				principalReadGrant(3, "/dav/principals/1/", 1),
				principalReadGrant(4, "/dav/principals/1/", 0),
				principalReadDeny(4, "/dav/principals/1/", 1),
				principalReadGrant(5, "DAV:authenticated", 0),
				principalReadGrant(6, "/dav/principals/2/", 0),
				principalReadGrant(7, "DAV:all", 0),
				principalReadGrant(8, "/dav/principals/1", 0),
				{ResourcePath: "/dav/principals/9", PrincipalHref: "/dav/principals/1/", IsGrant: true, Privilege: "write"},
				principalReadDeny(1, "/dav/principals/1/", 0),
			},
			want: []int64{1, 2, 4, 5, 7, 8},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			acls := &fakeACLRepo{entries: tt.entries}
			h := NewDavServer(Options{Store: &store.Store{Users: users, ACLEntries: acls}})
			body := principalSearchRequestBody("", searchDisplayName, principalSearchTerm{searchEmail, "example"})

			got := searchPrincipalsAs(t, h, &requester, body)

			if want := users.principalHrefsInListOrder(tt.want...); !slices.Equal(got, want) {
				t.Errorf("principals = %v, want %v", got, want)
			}
			if acls.listByResourcesCalls > 1 {
				t.Errorf("ACL reads = %d, want at most 1 for %d matching principals", acls.listByResourcesCalls, len(users.users))
			}
		})
	}
}

// TestPrincipalPropertySearchMatchesAcrossCaseAndText pins what a search matches over
// principals the requester may all read, ASCII and Unicode case aside, in the
// order the principals are listed.
func TestPrincipalPropertySearchMatchesAcrossCaseAndText(t *testing.T) {
	requester := store.User{ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner One"}
	users := newPrincipalSearchUserRepo(
		requester,
		store.User{ID: 2, PrimaryEmail: "alice@example.com", FullName: "Alice Adams"},
		store.User{ID: 3, PrimaryEmail: "malik@example.com", FullName: "Malik Ali"},
		store.User{ID: 4, PrimaryEmail: "bob@example.com", FullName: "Bob Brown"},
		store.User{ID: 5, PrimaryEmail: "percent@example.com", FullName: "100% Real"},
		store.User{ID: 6, PrimaryEmail: "under_score@example.com", FullName: "snake_case"},
		store.User{ID: 7, PrimaryEmail: "backslash@example.com", FullName: `Back\Slash`},
		// U+0130 lowers to "i" and U+212A KELVIN SIGN to "k"; U+0131 is a
		// lowercase letter of its own.
		store.User{ID: 8, PrimaryEmail: "ilker@example.org", FullName: "\u0130lker I\u015f\u0131k"},
		store.User{ID: 9, PrimaryEmail: "kelvin@example.org", FullName: "\u212Aelvin Klein"},
		store.User{ID: 10, PrimaryEmail: "jose@example.org", FullName: "Jos\u00e9 N\u00fa\u00f1ez"},
		// Neither a name nor an email: the display name is "Principal 11".
		store.User{ID: 11, PrimaryEmail: "", FullName: "   "},
		store.User{ID: 12, PrimaryEmail: "zed@example.net", FullName: ""},
		store.User{ID: 13, PrimaryEmail: "strasse@example.org", FullName: "Stra\u00dfe"},
	)
	all := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}
	withEmail := []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12, 13}
	var entries []store.ACLEntry
	for _, id := range all[1:] {
		entries = append(entries, principalReadGrant(id, "DAV:authenticated", 0))
	}
	search := func(props, match string) principalSearchTerm { return principalSearchTerm{props, match} }
	tests := []struct {
		name     string
		test     string
		searches []principalSearchTerm
		want     []int64
	}{
		{name: "display name", searches: []principalSearchTerm{search(searchDisplayName, "ali")}, want: []int64{2, 3}},
		{name: "email", searches: []principalSearchTerm{search(searchEmail, "ALI")}, want: []int64{2, 3}},
		{name: "address straddling the scheme", searches: []principalSearchTerm{search(searchAddress, "to:al")}, want: []int64{2}},
		{name: "address scheme", searches: []principalSearchTerm{search(searchAddress, "MAILTO:")}, want: withEmail},
		{name: "anyof", test: "anyof", searches: []principalSearchTerm{search(searchDisplayName, "alice"), search(searchEmail, "bob")}, want: []int64{2, 4}},
		{name: "allof disjoint", test: "allof", searches: []principalSearchTerm{search(searchDisplayName, "alice"), search(searchEmail, "bob")}},
		{name: "allof", searches: []principalSearchTerm{search(searchDisplayName, "ali"), search(searchEmail, "malik")}, want: []int64{3}},
		{name: "every property of a search", searches: []principalSearchTerm{search(searchDisplayName+searchEmail, "ali")}, want: []int64{2, 3}},
		{name: "a property not holding the text", searches: []principalSearchTerm{search(searchDisplayName+searchEmail, "adams")}},
		{name: "unsearchable property", searches: []principalSearchTerm{search(searchETag, "a")}},
		{name: "unsearchable beside searchable", searches: []principalSearchTerm{search(searchDisplayName+searchETag, "bob")}},
		{name: "anyof unsearchable", test: "anyof", searches: []principalSearchTerm{search(searchETag, "a"), search(searchDisplayName, "bob")}, want: []int64{4}},
		{name: "allof unsearchable", test: "allof", searches: []principalSearchTerm{search(searchETag, "a"), search(searchDisplayName, "bob")}},
		{name: "matching most principals", searches: []principalSearchTerm{search(searchDisplayName, "e")}, want: []int64{1, 2, 5, 6, 8, 9, 10, 12, 13}},
		{name: "percent", searches: []principalSearchTerm{search(searchDisplayName, "%")}, want: []int64{5}},
		{name: "percent and space", searches: []principalSearchTerm{search(searchDisplayName, "0% r")}, want: []int64{5}},
		{name: "underscore", searches: []principalSearchTerm{search(searchDisplayName+searchEmail, "_")}, want: []int64{6}},
		{name: "underscore as one character", searches: []principalSearchTerm{search(searchDisplayName, "n_k")}},
		{name: "backslash", searches: []principalSearchTerm{search(searchDisplayName, `\`)}, want: []int64{7}},
		{name: "backslash and letter", searches: []principalSearchTerm{search(searchDisplayName, `k\s`)}, want: []int64{7}},
		{name: "dotted capital I in a name", searches: []principalSearchTerm{search(searchDisplayName, "il")}, want: []int64{8}},
		{name: "dotted capital I in the text", searches: []principalSearchTerm{search(searchDisplayName, "\u0130LK")}, want: []int64{8}},
		{name: "kelvin sign in a name", searches: []principalSearchTerm{search(searchDisplayName, "ke")}, want: []int64{6, 8, 9}},
		{name: "kelvin sign in the text", searches: []principalSearchTerm{search(searchDisplayName, "\u212A")}, want: []int64{3, 6, 7, 8, 9}},
		{name: "ASCII capital I", searches: []principalSearchTerm{search(searchDisplayName, "I")}, want: []int64{2, 3, 8, 9, 11}},
		{name: "dotless i", searches: []principalSearchTerm{search(searchDisplayName, "\u0131")}, want: []int64{8}},
		{name: "accented letter", searches: []principalSearchTerm{search(searchDisplayName, "\u00c9")}, want: []int64{10}},
		{name: "sharp s", searches: []principalSearchTerm{search(searchDisplayName, "STRA\u00df")}, want: []int64{13}},
		{name: "sharp s not ss", searches: []principalSearchTerm{search(searchDisplayName, "ss")}},
		{name: "email of sharp s", searches: []principalSearchTerm{search(searchEmail, "STRASSE")}, want: []int64{13}},
		{name: "principal identifier", searches: []principalSearchTerm{search(searchDisplayName, "Principal 1")}, want: []int64{11}},
		{name: "principal identifier is no email", searches: []principalSearchTerm{search(searchEmail, "principal")}},
		{name: "email as display name", searches: []principalSearchTerm{search(searchDisplayName, "zed@")}, want: []int64{12}},
		{name: "anyof unsearchable non-ASCII", test: "anyof", searches: []principalSearchTerm{search(searchETag, "\u00e9"), search(searchDisplayName, "bob")}, want: []int64{4}},
		{name: "anyof non-ASCII and ASCII", test: "anyof", searches: []principalSearchTerm{search(searchDisplayName, "\u00e9"), search(searchEmail, "bob")}, want: []int64{4, 10}},
		{name: "address then display name", searches: []principalSearchTerm{search(searchAddress+searchDisplayName, "zed")}, want: []int64{12}},
	}
	unnarrowed := &principalSearchUserRepo{users: users.users, unnarrowed: true}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, prop := range []string{searchDisplayName + searchEmail + searchAddress + `<d:principal-URL/>`, ""} {
				body := principalSearchRequestBody(tt.test, prop, tt.searches...)
				acls := &fakeACLRepo{entries: entries}
				h := NewDavServer(Options{Store: &store.Store{Users: users, ACLEntries: acls}})

				rr := serveDirectAs(h, &requester, "REPORT", "/dav/principals/", "", body)

				if got, want := decodeMultistatus(t, rr).hrefs(), users.principalHrefsInListOrder(tt.want...); !slices.Equal(got, want) {
					t.Errorf("prop %q: principals = %v, want %v", prop, got, want)
				}
				if acls.listByResourcesCalls > 1 {
					t.Errorf("prop %q: ACL reads = %d, want at most 1", prop, acls.listByResourcesCalls)
				}
				reference := NewDavServer(Options{Store: &store.Store{Users: unnarrowed, ACLEntries: &fakeACLRepo{entries: entries}}})
				if want := serveDirectAs(reference, &requester, "REPORT", "/dav/principals/", "", body).Body.String(); rr.Body.String() != want {
					t.Errorf("prop %q: answer differs from the search over every principal:\n got %s\nwant %s", prop, rr.Body.String(), want)
				}
			}
		})
	}
}

func TestPrincipalPropertySearchRefusesBlankText(t *testing.T) {
	requester := store.User{ID: 1, PrimaryEmail: "owner@example.com", FullName: "Owner"}
	h := NewDavServer(Options{Store: &store.Store{Users: newPrincipalSearchUserRepo(requester), ACLEntries: &fakeACLRepo{}}})
	for _, match := range []string{"", "  "} {
		body := principalSearchRequestBody("", searchDisplayName, principalSearchTerm{searchDisplayName, match})
		if rr := serveDirectAs(h, &requester, "REPORT", "/dav/principals/", "", body); rr.Code != http.StatusBadRequest {
			t.Errorf("match %q: status = %d, want 400: %s", match, rr.Code, rr.Body.String())
		}
	}
}

// TestPrincipalPropertySearchACLReadsDoNotGrowWithMatches holds the ACL
// reads of a search to a number that does not depend on how many principals
// it matches, with and without the ACL properties that decorate each answer.
func TestPrincipalPropertySearchACLReadsDoNotGrowWithMatches(t *testing.T) {
	aclReads := func(t *testing.T, principals int, prop string) int {
		t.Helper()
		users := make([]store.User, principals)
		var entries []store.ACLEntry
		for i := range users {
			id := int64(i + 1)
			users[i] = store.User{ID: id, PrimaryEmail: fmt.Sprintf("user%03d@example.com", id), FullName: fmt.Sprintf("User %03d", id)}
			if id%2 == 0 {
				entries = append(entries, principalReadGrant(id, "DAV:authenticated", 0))
			}
		}
		acls := &fakeACLRepo{entries: entries}
		h := NewDavServer(Options{Store: &store.Store{Users: newPrincipalSearchUserRepo(users...), ACLEntries: acls}})
		body := principalSearchRequestBody("anyof", prop,
			principalSearchTerm{searchDisplayName, "user"},
			principalSearchTerm{searchEmail, "user"},
			principalSearchTerm{searchAddress, "user"})

		got := searchPrincipalsAs(t, h, &users[0], body)

		if want := principals/2 + 1; len(got) != want {
			t.Fatalf("%d principals: answered %d, want %d", principals, len(got), want)
		}
		return acls.listByResourcesCalls
	}
	for _, prop := range []string{
		searchDisplayName + `<d:principal-URL/>` + searchAddress,
		`<d:current-user-privilege-set/><d:acl/>`,
	} {
		few, many := aclReads(t, 5, prop), aclReads(t, 60, prop)
		if few != 1 || many != 1 {
			t.Errorf("prop %s: ACL reads = %d for 5 principals and %d for 60, want 1", prop, few, many)
		}
	}
}
