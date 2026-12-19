package store

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// TestPostgresLoweredUserTextMapsAsDocumented checks loweredUserText over
// every character PostgreSQL's text holds, whatever the database's locale:
// the ASCII capitals and the characters of toLowerIntoASCII change, to what
// strings.ToLower makes of them, and nothing else does. The characters are
// lowered as one text, which each maps on its own.
func TestPostgresLoweredUserTextMapsAsDocumented(t *testing.T) {
	pool := pgtest.Open(t, "calcard_user_search_lowering", "", 0)
	query := `SELECT ` + loweredUserText("string_agg(chr(cp), '' ORDER BY cp)") + `
FROM generate_series(1, 1114111) cp WHERE cp NOT BETWEEN 55296 AND 57343`
	var lowered string
	if err := pool.QueryRowContext(t.Context(), query).Scan(&lowered); err != nil {
		t.Fatalf("lower every character: %v", err)
	}
	r := rune(0)
	for _, got := range lowered {
		for r++; !utf8.ValidRune(r); r++ {
		}
		want := r
		if 'A' <= r && r <= 'Z' {
			want = r + ('a' - 'A')
		} else if intoASCII, ok := toLowerIntoASCII[r]; ok {
			want = rune(intoASCII[0])
		}
		if got != want {
			t.Errorf("lowered %U = %U, want %U", r, got, want)
		}
	}
	if r != unicode.MaxRune {
		t.Errorf("lowered text ends at %U, want %U", r, unicode.MaxRune)
	}
}

// userSearchCorpus holds users whose fields hold every kind of text the
// search has to get right: ASCII in either case, the characters that lower
// into ASCII, letters that lower to other non-ASCII letters, LIKE's
// metacharacters, blank names, and no email. No two share the order key.
var userSearchCorpus = []struct{ email, fullName string }{
	{"alice@example.com", "Alice Adams"},
	{"MALIK@Example.COM", "MALIK ALI"},
	{"ilker@example.org", "\u0130lker I\u015f\u0131k"},
	{"istanbul@example.org", "\u0130STANBUL"},
	{"kelvin@example.org", "\u212Aelvin Klein"},
	{"\u212Aat@example.org", "Kat"},
	{"angstrom@example.org", "\u212Bngstr\u00f6m"},
	{"jose@example.org", "Jos\u00e9 N\u00da\u00d1EZ"},
	{"strasse@example.org", "STRA\u1e9eE"},
	{"sigma@example.org", "\u03a3\u03af\u03c3\u03c5\u03c6\u03bf\u03c2"},
	{"percent@example.com", "100% Real"},
	{"under_score@example.com", "snake_case"},
	{"backslash@example.com", `Back\Slash`},
	{"tab@example.com", "Tab\tName"},
	{"emoji@example.com", "Party \U0001F389 Time"},
	{"combining@example.com", "Cafe\u0301"},
	{"titlecase@example.com", "\u01c5ungla"},
	{"", "No Email"},
	{"", "   "},
	{"", ""},
	{"nbsp@example.com", "\u00a0"},
	{"blank@example.com", "  "},
	{"named-by-email@example.net", ""},
}

var userSearchNeedles = []string{
	"a", "i", "k", "s", "e", "ali", "ist", "kel", "ka", "ngstr", "stra", "jos", "nez", "caf",
	"%", "_", `\`, "a_b", "e_c", "0% r", `k\s`, "%%", "\t", " ", "  ",
	"principal", "principal 1", "mailto:", "to:a", "@", "example.c", "dzu", "zzz",
}

// TestPostgresListActiveContainingIsListActiveFilteredByToLower checks the
// SQL predicate against its Go contract: for every needle and field, the
// users ListActiveContaining returns are exactly those of ListActive one of
// whose fields, lowered by strings.ToLower, holds the needle, in ListActive's
// order under the database's own collation.
func TestPostgresListActiveContainingIsListActiveFilteredByToLower(t *testing.T) {
	pool := pgtest.Open(t, "calcard_user_search", pgtest.RepoPath(t, "db.sql"), 0)
	ctx := t.Context()
	for i, user := range userSearchCorpus {
		if _, err := pool.ExecContext(ctx, `INSERT INTO users (oauth_subject, primary_email, full_name) VALUES ($1, $2, $3)`,
			fmt.Sprintf("subject-%d", i), user.email, user.fullName); err != nil {
			t.Fatalf("insert user %d: %v", i, err)
		}
	}
	var collation string
	if err := pool.QueryRowContext(ctx, `SELECT datcollate FROM pg_database WHERE datname = current_database()`).Scan(&collation); err != nil {
		t.Fatalf("read the database collation: %v", err)
	}
	t.Logf("database collation %s", collation)
	s := New(pool)
	all, err := s.Users.ListActive(ctx)
	if err != nil {
		t.Fatalf("ListActive: %v", err)
	}
	fields := []struct {
		name   string
		search func(term string) ActiveUserSearch
		texts  func(User) []string
	}{
		{"display name", func(term string) ActiveUserSearch { return ActiveUserSearch{DisplayName: []string{term}} },
			func(u User) []string { return []string{u.FullName, u.PrimaryEmail, fmt.Sprintf("Principal %d", u.ID)} }},
		{"email", func(term string) ActiveUserSearch { return ActiveUserSearch{Email: []string{term}} },
			func(u User) []string { return []string{u.PrimaryEmail} }},
		{"mailto email", func(term string) ActiveUserSearch { return ActiveUserSearch{MailtoEmail: []string{term}} },
			func(u User) []string { return []string{"mailto:" + u.PrimaryEmail} }},
	}
	for _, field := range fields {
		for _, needle := range userSearchNeedles {
			got, err := s.Users.ListActiveContaining(ctx, field.search(needle))
			if err != nil {
				t.Fatalf("%s %q: %v", field.name, needle, err)
			}
			want := usersHolding(all, needle, field.texts)
			if !slices.Equal(userIDs(got), userIDs(want)) {
				t.Errorf("%s %q: users %v, want %v", field.name, needle, userIDs(got), userIDs(want))
			}
		}
	}

	combined := ActiveUserSearch{DisplayName: []string{"kel", "zzz"}, Email: []string{"under_"}, MailtoEmail: []string{"to:a"}}
	got, err := s.Users.ListActiveContaining(ctx, combined)
	if err != nil {
		t.Fatalf("combined search: %v", err)
	}
	want := slices.DeleteFunc(slices.Clone(all), func(u User) bool {
		return !holdsAny(u, combined.DisplayName, fields[0].texts) && !holdsAny(u, combined.Email, fields[1].texts) && !holdsAny(u, combined.MailtoEmail, fields[2].texts)
	})
	if !slices.Equal(userIDs(got), userIDs(want)) {
		t.Errorf("combined search: users %v, want %v", userIDs(got), userIDs(want))
	}

	none, err := s.Users.ListActiveContaining(ctx, ActiveUserSearch{})
	if err != nil || len(none) != 0 {
		t.Errorf("empty search = %v, %v; want no users", userIDs(none), err)
	}
	if _, err := s.Users.ListActiveContaining(ctx, ActiveUserSearch{Email: []string{"Ali"}}); err == nil {
		t.Error("search for an uppercase term succeeded, want an error")
	}
}

func usersHolding(users []User, needle string, texts func(User) []string) []User {
	return slices.DeleteFunc(slices.Clone(users), func(u User) bool { return !holdsAny(u, []string{needle}, texts) })
}

func holdsAny(u User, needles []string, texts func(User) []string) bool {
	for _, text := range texts(u) {
		for _, needle := range needles {
			if strings.Contains(strings.ToLower(text), needle) {
				return true
			}
		}
	}
	return false
}

func userIDs(users []User) []int64 {
	ids := make([]int64, len(users))
	for i, u := range users {
		ids[i] = u.ID
	}
	return ids
}
