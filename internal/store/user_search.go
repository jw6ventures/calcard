package store

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/lib/pq"
)

// ActiveUserSearch names the terms ListActiveContaining looks for in each
// field of a user. Terms are lowercase ASCII without NUL.
type ActiveUserSearch struct {
	// DisplayName terms are looked for in the full name, the primary email
	// and "Principal <id>": the texts a user's DAV display name is taken from.
	DisplayName []string
	// Email terms are looked for in the primary email.
	Email []string
	// MailtoEmail terms are looked for in "mailto:" followed by the primary
	// email.
	MailtoEmail []string
}

func (s ActiveUserSearch) validate() error {
	for _, terms := range [][]string{s.DisplayName, s.Email, s.MailtoEmail} {
		for _, term := range terms {
			for i := range len(term) {
				if c := term[i]; c == 0 || c >= 0x80 || ('A' <= c && c <= 'Z') {
					return fmt.Errorf("user search term %q is not lowercase ASCII without NUL", term)
				}
			}
		}
	}
	return nil
}

// loweredUserText is the SQL text of field lowered as strings.ToLower lowers
// it, as far as an ASCII term can tell. Under the C collation lower() maps the
// 26 ASCII capitals alone, whatever the database's locale (a Turkish ctype
// would lower I to a dotless i), and the two non-ASCII characters
// strings.ToLower maps into ASCII are replaced after it. strings.ToLower maps
// one character at a time, and every other non-ASCII character to non-ASCII
// text (TestToLowerMapsIntoASCIIOnlyFromASCIIAndTwoCharacters), which this
// leaves non-ASCII as it is. A run of ASCII text in either lowering is
// therefore the lowering of the same run of characters in field, so either
// holds an ASCII term exactly when the other does. COLLATE "C" also makes
// LIKE compare characters as written.
func loweredUserText(field string) string {
	return `replace(replace(lower((` + field + `) COLLATE "C"), '` + "\u0130" + `', 'i'), '` + "\u212A" + `', 'k')`
}

// ListActiveContaining returns, in ListActive's order, exactly the active
// users one of whose fields, lowered by strings.ToLower, holds one of the
// terms search gives for that field.
func (r *userRepo) ListActiveContaining(ctx context.Context, search ActiveUserSearch) ([]User, error) {
	if err := search.validate(); err != nil {
		return nil, err
	}
	var clauses []string
	var args []any
	holds := func(field string, terms []string) {
		if len(terms) == 0 {
			return
		}
		patterns := make([]string, len(terms))
		for i, term := range terms {
			patterns[i] = "%" + likeEscape(term) + "%"
		}
		args = append(args, pq.Array(patterns))
		clauses = append(clauses, loweredUserText(field)+` LIKE ANY ($`+strconv.Itoa(len(args))+`::text[])`)
	}
	holds("full_name", search.DisplayName)
	holds("primary_email", slices.Concat(search.DisplayName, search.Email))
	holds("'Principal ' || id", search.DisplayName)
	holds("'mailto:' || primary_email", search.MailtoEmail)
	if len(clauses) == 0 {
		return nil, nil
	}
	q := `SELECT id, oauth_subject, primary_email, full_name, first_name, created_at, last_login_at, onboarding_completed_at, week_start
FROM users WHERE last_login_at IS NOT NULL AND (` + strings.Join(clauses, " OR ") + `)
ORDER BY COALESCE(NULLIF(full_name, ''), primary_email), primary_email`
	defer observeDB(ctx, "users.list_active_containing")()
	return queryMembers(ctx, r.pool, q, scanUser, args...)
}

func (r *userRepo) ListByIDs(ctx context.Context, ids []int64) ([]User, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	const q = `SELECT id, oauth_subject, primary_email, full_name, first_name, created_at, last_login_at, onboarding_completed_at, week_start FROM users WHERE id = ANY($1)`
	defer observeDB(ctx, "users.list_by_ids")()
	return queryMembers(ctx, r.pool, q, scanUser, pq.Array(ids))
}

func scanUser(scan rowScanner) (User, error) {
	var u User
	err := scan(&u.ID, &u.OAuthSubject, &u.PrimaryEmail, &u.FullName, &u.FirstName, &u.CreatedAt, &u.LastLoginAt, &u.OnboardingCompletedAt, &u.WeekStart)
	return u, err
}
