package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"
)

// A transaction defers the CTag moves of one address book's contact writes,
// named by its id, and no other book's; a deferred removal still leaves its
// tombstone, which moves the book's sync token; any other value of the
// setting, on included, defers nothing; and the setting ends with the
// transaction, however it ends.
func TestPostgres_AddressBookCTagDeferralCoversOneBookForOneTransaction(t *testing.T) {
	pool := newPostgresPool(t)
	ctx := context.Background()
	var userID, deferredID, otherID int64
	if err := pool.QueryRowContext(ctx, `INSERT INTO users (oauth_subject, primary_email) VALUES ('deferral', 'deferral@example.test') RETURNING id`).Scan(&userID); err != nil {
		t.Fatal(err)
	}
	for name, id := range map[string]*int64{"deferred": &deferredID, "other": &otherID} {
		if err := pool.QueryRowContext(ctx, `INSERT INTO address_books (user_id, name) VALUES ($1, $2) RETURNING id`, userID, name).Scan(id); err != nil {
			t.Fatal(err)
		}
	}
	conn, err := pool.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	type querier interface {
		QueryRowContext(context.Context, string, ...any) *sql.Row
		ExecContext(context.Context, string, ...any) (sql.Result, error)
	}
	version := func(q querier, id int64) (ctag int64, token time.Time) {
		t.Helper()
		if err := q.QueryRowContext(ctx, `SELECT ctag, updated_at FROM address_books WHERE id=$1`, id).Scan(&ctag, &token); err != nil {
			t.Fatal(err)
		}
		return ctag, token
	}
	exec := func(q querier, query string, args ...any) {
		t.Helper()
		if _, err := q.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	const insert = `INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag) VALUES ($1, $2, $2, 'BEGIN:VCARD', 'etag')`
	exec(conn, insert, deferredID, "removed")
	setting := func() string {
		t.Helper()
		var value sql.NullString
		if err := conn.QueryRowContext(ctx, `SELECT current_setting('calcard.defer_address_book_ctag', true)`).Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value.String
	}

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	deferredCTag, deferredToken := version(tx, deferredID)
	otherCTag, _ := version(tx, otherID)
	if err := deferAddressBookCTagTx(ctx, tx, deferredID, func() error {
		exec(tx, insert, deferredID, "deferred-1")
		exec(tx, `UPDATE contacts SET etag = 'etag-2' WHERE address_book_id = $1 AND uid = 'deferred-1'`, deferredID)
		exec(tx, insert, otherID, "other-1")
		if got, _ := version(tx, deferredID); got != deferredCTag {
			t.Errorf("deferred book's ctag moved from %d to %d on insert and update", deferredCTag, got)
		}
		exec(tx, `DELETE FROM contacts WHERE address_book_id = $1 AND uid = 'removed'`, deferredID)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ctag, token := version(tx, deferredID)
	if ctag != deferredCTag {
		t.Errorf("deferred book's ctag moved from %d to %d", deferredCTag, ctag)
	}
	if !token.After(deferredToken) {
		t.Errorf("a deferred removal left the book's sync token at %s, want past %s", token.Format(time.RFC3339Nano), deferredToken.Format(time.RFC3339Nano))
	}
	var tombstones int
	if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM deleted_resources WHERE resource_type = 'contact' AND collection_id = $1 AND uid = 'removed' AND deleted_at = $2`, deferredID, token).Scan(&tombstones); err != nil {
		t.Fatal(err)
	}
	if tombstones != 1 {
		t.Errorf("a deferred removal left %d tombstones stamped with the book's token, want 1", tombstones)
	}
	if got, _ := version(tx, otherID); got != otherCTag+1 {
		t.Errorf("another book's ctag = %d, want %d", got, otherCTag+1)
	}
	exec(tx, `SELECT set_config('calcard.defer_address_book_ctag', 'on', true)`)
	exec(tx, insert, deferredID, "deferred-3")
	if got, _ := version(tx, deferredID); got != deferredCTag+1 {
		t.Errorf("with the setting on, a write moved the ctag to %d, want %d", got, deferredCTag+1)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}

	failure := errors.New("member write failed")
	tx, err = conn.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := deferAddressBookCTagTx(ctx, tx, deferredID, func() error { return failure }); !errors.Is(err, failure) {
		t.Fatalf("deferAddressBookCTagTx() error = %v, want %v", err, failure)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if value := setting(); value == fmt.Sprint(deferredID) {
		t.Fatalf("the deferral outlived its transaction: setting = %q", value)
	}
	before, _ := version(conn, deferredID)
	exec(conn, insert, deferredID, "after")
	if got, _ := version(conn, deferredID); got != before+1 {
		t.Errorf("a write after the transaction moved the ctag from %d to %d, want %d", before, got, before+1)
	}
}
