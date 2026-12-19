package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/lib/pq"
)

// explainPlan runs query under EXPLAIN ANALYZE, in a transaction that is
// rolled back, as a prepared statement executed with args written as literals,
// with plan_cache_mode set to planCacheMode: a custom plan reads the arguments
// as constants, a generic one as parameters.
func explainPlan(t *testing.T, pool *sql.DB, planCacheMode, query string, args ...any) (map[string]any, string) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SET LOCAL plan_cache_mode = `+planCacheMode); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `PREPARE explained AS `+query); err != nil {
		t.Fatalf("prepare %.60q: %v", query, err)
	}
	defer tx.ExecContext(ctx, `DEALLOCATE explained`)
	literals := make([]string, len(args))
	for i, arg := range args {
		literals[i] = pq.QuoteLiteral(fmt.Sprint(arg))
	}
	execute := `EXPLAIN (ANALYZE, TIMING OFF, COSTS OFF, FORMAT JSON) EXECUTE explained`
	if len(literals) != 0 {
		execute += "(" + strings.Join(literals, ", ") + ")"
	}
	var raw []byte
	if err := tx.QueryRowContext(ctx, execute).Scan(&raw); err != nil {
		t.Fatalf("explain %.60q: %v", query, err)
	}
	var plans []struct {
		Plan map[string]any `json:"Plan"`
	}
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("decode plan: %v\n%s", err, raw)
	}
	return plans[0].Plan, string(raw)
}

// planReads reports whether plan reads index, and the relations it scans
// sequentially.
func planReads(plan map[string]any, index string) (readsIndex bool, seqScanned []string) {
	walkPlan(plan, func(node map[string]any) {
		if node["Node Type"] == "Seq Scan" {
			name, _ := node["Relation Name"].(string)
			seqScanned = append(seqScanned, name)
		}
		if node["Index Name"] == index {
			readsIndex = true
		}
	})
	return readsIndex, seqScanned
}

// The calendars a user owns are read by owner from an index, by every reader
// that starts from the user: the calendar-home and dashboard listings, the
// calendars page and the default-calendar check at sign-in, which all used to
// read every tenant's calendars.
func TestPostgres_OwnedCalendarsAreReadFromAnIndex(t *testing.T) {
	pool := newPostgresPool(t)
	ctx := context.Background()
	if _, err := pool.ExecContext(ctx, `
INSERT INTO users (oauth_subject, primary_email) SELECT 'tenant-' || g, 'tenant-' || g || '@example.test' FROM generate_series(1, 3000) g;
INSERT INTO calendars (user_id, name) SELECT u.id, 'Calendar ' || k FROM users u, generate_series(1, 2) k;
ANALYZE users;
ANALYZE calendars`); err != nil {
		t.Fatalf("seed tenants: %v", err)
	}
	var userID int64
	if err := pool.QueryRowContext(ctx, `SELECT id FROM users WHERE oauth_subject = 'tenant-1500'`).Scan(&userID); err != nil {
		t.Fatal(err)
	}
	for name, query := range map[string]string{
		"ListAccessible":         listAccessibleCalendarsQuery,
		"ListByUser":             `SELECT id, user_id, name FROM calendars WHERE user_id=$1 ORDER BY created_at`,
		"default calendar check": `SELECT EXISTS (SELECT 1 FROM calendars WHERE user_id=$1)`,
	} {
		plan, raw := explainPlan(t, pool, "force_custom_plan", query, userID)
		readsIndex, seqScanned := planReads(plan, "idx_calendars_user_id")
		for _, relation := range seqScanned {
			if relation == "calendars" {
				t.Errorf("%s scans every calendar: %s", name, raw)
			}
		}
		if !readsIndex {
			t.Errorf("%s does not read idx_calendars_user_id: %s", name, raw)
		}
	}
}

// A page of an address book's contacts, in the list's display-name order, is
// read in that order from an index, so a page costs its offset and limit
// rather than a sort of the whole book. The queries are those
// contactRepo.ListForBookPaginated and ContactListing.Page send, the latter
// selecting every contact but none.
func TestPostgres_ContactPageIsReadInListOrderFromAnIndex(t *testing.T) {
	pool := newPostgresPool(t)
	ctx := context.Background()
	var bookID int64
	if err := pool.QueryRowContext(ctx, `
WITH owner AS (INSERT INTO users (oauth_subject, primary_email) VALUES ('pages', 'pages@example.test') RETURNING id)
INSERT INTO address_books (user_id, name) SELECT owner.id, 'Book ' || g FROM owner, generate_series(1, 40) g RETURNING id`).Scan(&bookID); err != nil {
		t.Fatalf("seed address books: %v", err)
	}
	if _, err := pool.ExecContext(ctx, fmt.Sprintf(`
ALTER TABLE contacts DISABLE TRIGGER USER;
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name)
SELECT b.id, 'c-' || n, 'c-' || n, 'BEGIN:VCARD', 'etag', CASE WHEN n %% 40 = 0 THEN NULL ELSE initcap(md5(n::text)) END
FROM address_books b, generate_series(1, CASE WHEN b.id = %d THEN 4000 ELSE 200 END) n;
ALTER TABLE contacts ENABLE TRIGGER USER;
ANALYZE contacts`, bookID)); err != nil {
		t.Fatalf("seed contacts: %v", err)
	}
	const order = ` ORDER BY LOWER(COALESCE(display_name, '')) ASC, id ASC`
	for name, test := range map[string]struct {
		query string
		args  []any
	}{
		"ListForBookPaginated": {`SELECT ` + contactColumns + ` FROM contacts WHERE address_book_id=$1` + order + ` LIMIT $2 OFFSET $3`, []any{bookID, 50, 100}},
		"ContactListing.Page":  {`SELECT ` + contactColumns + ` FROM contacts WHERE address_book_id=$1 AND NOT (id = ANY($2))` + order + ` LIMIT $3 OFFSET $4`, []any{bookID, "{}", 50, 100}},
	} {
		for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
			plan, raw := explainPlan(t, pool, mode, test.query, test.args...)
			readsIndex, seqScanned := planReads(plan, "idx_contacts_list_order")
			walkPlan(plan, func(node map[string]any) {
				if node["Node Type"] == "Sort" || node["Node Type"] == "Incremental Sort" {
					t.Errorf("%s (%s) sorts the book: %s", name, mode, raw)
				}
			})
			if !readsIndex || len(seqScanned) != 0 {
				t.Errorf("%s (%s) does not read the page from idx_contacts_list_order: %s", name, mode, raw)
			}
		}
	}
}

// The dead properties, ACL entries and locks at and beneath a collection are
// read by path from an index when the collection is deleted, moved or
// replaced, whatever the database's collation and however the statement is
// planned. Under a linguistic collation the default btree on resource_path
// serves neither a prefix LIKE nor a byte-wise range.
func TestPostgres_CalendarTreeStateIsReadFromAnIndex(t *testing.T) {
	pool := newPostgresPool(t)
	ctx := context.Background()
	var userID int64
	if err := pool.QueryRowContext(ctx, `INSERT INTO users (oauth_subject, primary_email) VALUES ('tree-index', 'tree-index@example.test') RETURNING id`).Scan(&userID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml)
SELECT '/dav/calendars/' || (n %% 500) || '/member-' || n || '.ics', 'urn:test', 'p', 'v' FROM generate_series(1, 20000) AS n;
INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege)
SELECT '/dav/calendars/' || (n %% 500) || '/member-' || n || '.ics', '/dav/principals/2/', TRUE, 'read' FROM generate_series(1, 20000) AS n;
INSERT INTO locks (token, resource_path, user_id, depth, expires_at)
SELECT 'opaquelocktoken:' || n, '/dav/calendars/' || (n %% 500) || '/member-' || n || '.ics', %d, '0', NOW() + INTERVAL '1 hour' FROM generate_series(1, 20000) AS n;
ANALYZE dav_dead_properties;
ANALYZE acl_entries;
ANALYZE locks`, userID)); err != nil {
		t.Fatalf("seed tree state: %v", err)
	}
	const root = "/dav/calendars/42"
	low, high := treeStateBounds(root)
	indexes := map[string]string{
		"dav_dead_properties": "idx_dav_dead_properties_resource_path_pattern",
		"acl_entries":         "idx_acl_resource_path_pattern",
		"locks":               "idx_locks_resource_path_pattern",
	}
	for table, index := range indexes {
		statements := map[string]struct {
			query string
			args  []any
		}{
			"delete": {treeStateDeleteQuery(table), []any{root, low, high}},
		}
		if table != "locks" {
			statements["move"] = struct {
				query string
				args  []any
			}{treeStateMoveQuery(table), []any{root, low, high, "/dav/calendars/9999"}}
		}
		for name, statement := range statements {
			for _, mode := range []string{"force_custom_plan", "force_generic_plan"} {
				plan, raw := explainPlan(t, pool, mode, statement.query, statement.args...)
				readsIndex, seqScanned := planReads(plan, index)
				if len(seqScanned) != 0 {
					t.Errorf("%s of %s (%s) scans %v: %s", name, table, mode, seqScanned, raw)
				}
				if !readsIndex {
					t.Errorf("%s of %s (%s) does not read %s: %s", name, table, mode, index, raw)
				}
			}
		}
	}
}
