package store

import (
	"context"
	"database/sql"
	"slices"
	"strconv"
	"testing"
)

// calendarTreeStatePaths are paths at, beneath and beside the collection
// /dav/calendars/12, keyed by whether they are the collection's or a
// descendant's: member names holding LIKE's wildcards and escape, a member
// stored under a name ending in a slash, non-ASCII names, and siblings that
// share the collection's spelling as a prefix without lying beneath it.
var calendarTreeStatePaths = map[string]bool{
	"/dav/calendars/12":               true,
	"/dav/calendars/12/":              true,
	"/dav/calendars/12/a.ics":         true,
	"/dav/calendars/12/100%.ics":      true,
	"/dav/calendars/12/a_b.ics":       true,
	`/dav/calendars/12/back\slash`:    true,
	`/dav/calendars/12/%_\`:           true,
	"/dav/calendars/12/日本.ics":        true,
	"/dav/calendars/12/nested/deeper": true,
	"/dav/calendars/12//double":       true,
	"/dav/calendars/1":                false,
	"/dav/calendars/120":              false,
	"/dav/calendars/123/x.ics":        false,
	"/dav/calendars/12x/y.ics":        false,
	"/dav/calendars/12.ics":           false,
	"/dav/calendars/12-":              false,
	"/dav/calendars/12%/z":            false,
	"/dav/calendars/12_/z":            false,
	"/dav/calendars/12\\/z":           false,
	"/dav/calendars/12 /z":            false,
	"/dav/calendars/12\u00a0/z":       false,
	"/dav/calendars/1/2/x.ics":        false,
	"/dav/addressbooks/12/a":          false,
}

func seedCalendarTreeState(t *testing.T, pool *sql.DB) {
	t.Helper()
	ctx := context.Background()
	var userID int64
	if err := pool.QueryRowContext(ctx, `INSERT INTO users (oauth_subject, primary_email) VALUES ('tree', 'tree@example.test') RETURNING id`).Scan(&userID); err != nil {
		t.Fatal(err)
	}
	n := 0
	for path := range calendarTreeStatePaths {
		n++
		for _, statement := range []struct {
			query string
			args  []any
		}{
			{`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege) VALUES ($1, '/dav/principals/2/', TRUE, 'read')`, []any{path}},
			{`INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml) VALUES ($1, 'urn:test', 'p', 'v')`, []any{path}},
			{`INSERT INTO locks (token, resource_path, user_id, depth, expires_at) VALUES ($1, $2, $3, '0', NOW() + INTERVAL '1 hour')`, []any{"opaquelocktoken:tree-" + strconv.Itoa(n), path, userID}},
		} {
			if _, err := pool.ExecContext(ctx, statement.query, statement.args...); err != nil {
				t.Fatalf("seed %q: %v", path, err)
			}
		}
	}
}

func calendarTreeStateRows(t *testing.T, pool *sql.DB, table string) []string {
	t.Helper()
	rows, err := pool.QueryContext(context.Background(), `SELECT resource_path FROM `+table+` ORDER BY resource_path COLLATE "C"`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var paths []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			t.Fatal(err)
		}
		paths = append(paths, path)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return paths
}

func runInTx(t *testing.T, pool *sql.DB, body func(*sql.Tx) error) {
	t.Helper()
	tx, err := pool.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := body(tx); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

// Deleting a collection's state removes the rows at its path and at every path
// beneath it, from each table it covers, and no row of a path beside it,
// whatever characters the paths hold.
func TestPostgres_DeleteCalendarTreeStateRemovesExactlyTheTree(t *testing.T) {
	pool := newPostgresPool(t)
	seedCalendarTreeState(t, pool)
	var want []string
	for path, inTree := range calendarTreeStatePaths {
		if !inTree {
			want = append(want, path)
		}
	}
	slices.Sort(want)

	runInTx(t, pool, func(tx *sql.Tx) error {
		return deleteCalendarTreeStateTx(context.Background(), tx, "/dav/calendars/12", true)
	})
	for _, table := range []string{"acl_entries", "dav_dead_properties", "locks"} {
		if got := calendarTreeStateRows(t, pool, table); !slices.Equal(got, want) {
			t.Errorf("%s after the delete = %q, want %q", table, got, want)
		}
	}
}

// Moving a collection's state rebinds the rows at its path and beneath it to
// the same place under the destination, and leaves the rows beside it.
func TestPostgres_MoveCalendarTreeStateRebindsExactlyTheTree(t *testing.T) {
	pool := newPostgresPool(t)
	seedCalendarTreeState(t, pool)
	const from, to = "/dav/calendars/12", "/dav/calendars/99"
	var want []string
	for path, inTree := range calendarTreeStatePaths {
		if inTree {
			path = to + path[len(from):]
		}
		want = append(want, path)
	}
	slices.Sort(want)

	runInTx(t, pool, func(tx *sql.Tx) error {
		return moveCalendarTreeStateTx(context.Background(), tx, from, to)
	})
	for _, table := range []string{"acl_entries", "dav_dead_properties"} {
		if got := calendarTreeStateRows(t, pool, table); !slices.Equal(got, want) {
			t.Errorf("%s after the move = %q, want %q", table, got, want)
		}
	}
}
