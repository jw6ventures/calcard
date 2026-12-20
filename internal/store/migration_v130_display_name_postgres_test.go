package store

import (
	"database/sql"
	"math/rand/v2"
	"strings"
	"testing"
	"time"
)

// v1.1.9 stored the whole FN in display_name, and v1.2.0 left it whole. The
// v1.3.0 contact list index adds the row id beside the lowered name, so a name
// near the size the release's own (address_book_id, display_name) index took
// no longer fits an index entry. The upgrade cuts every name longer than a
// write stores to what a write stores, at a character boundary, keeping the
// column's collation, and builds the index. The cards, their ETags and their
// last_modified stay as they are, and the address book's CTag and sync token
// do not move: only a derived column changed. Applying the file again changes
// nothing.
func TestPostgres_V130MigrationCutsLegacyDisplayNamesToTheIndexedLength(t *testing.T) {
	pool := newV119ReleasePool(t)
	var bookID int64
	if err := pool.QueryRow(`
WITH seeded_user AS (
    INSERT INTO users (oauth_subject, primary_email) VALUES ('subject-display-names', 'display-names@example.test')
    RETURNING id
)
INSERT INTO address_books (user_id, name) SELECT id, 'Contacts' FROM seeded_user RETURNING id`).Scan(&bookID); err != nil {
		t.Fatalf("seed user and address book: %v", err)
	}

	// Lowercase letters and digits drawn at random neither compress nor change
	// under LOWER, so the name takes as much of an index entry as its length.
	random := rand.New(rand.NewPCG(1, 2))
	const alphabet = "abcdefghijklmnopqrstuvwxyz0123456789"
	incompressible := make([]byte, 2680)
	for i := range incompressible {
		incompressible[i] = alphabet[random.IntN(len(alphabet))]
	}
	names := map[string]*string{
		"near-limit":  ptr(string(incompressible)),
		"two-byte":    ptr(strings.Repeat("a", 1023) + "é" + "tail"),
		"three-byte":  ptr(strings.Repeat("a", 1022) + "€" + "tail"),
		"four-byte":   ptr(strings.Repeat("a", 1021) + "😀" + "tail"),
		"at-limit":    ptr(strings.Repeat("a", 1020) + "😀"),
		"blank-head":  ptr(strings.Repeat(" ", 1021) + "\u3000" + "Ada"),
		"short-blank": ptr("   "),
		"short":       ptr("Ada Lovelace"),
		"unnamed":     nil,
	}
	for uid, name := range names {
		fn := "Unnamed"
		if name != nil {
			fn = *name
		}
		if _, err := pool.Exec(`
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, last_modified)
VALUES ($1, $2, $2 || '.vcf', $3, 'etag-' || $2, $4, '2026-01-01T00:00:00Z')`,
			bookID, uid, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:"+uid+"\r\nFN:"+fn+"\r\nEND:VCARD\r\n", name); err != nil {
			t.Fatalf("seed %s: %v", uid, err)
		}
	}
	applyV120Migration(t, pool)

	type contactRow struct {
		rawVCard, etag string
		displayName    sql.NullString
		lastModified   time.Time
	}
	contacts := func() map[string]contactRow {
		t.Helper()
		rows, err := pool.Query(`SELECT uid, raw_vcard, etag, display_name, last_modified FROM contacts`)
		if err != nil {
			t.Fatalf("read contacts: %v", err)
		}
		defer rows.Close()
		read := map[string]contactRow{}
		for rows.Next() {
			var uid string
			var row contactRow
			if err := rows.Scan(&uid, &row.rawVCard, &row.etag, &row.displayName, &row.lastModified); err != nil {
				t.Fatalf("scan contact: %v", err)
			}
			read[uid] = row
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("read contacts: %v", err)
		}
		return read
	}
	type bookState struct {
		ctag      int64
		syncToken time.Time
		tombs     int
	}
	book := func() bookState {
		t.Helper()
		var state bookState
		if err := pool.QueryRow(`SELECT ctag, updated_at, (SELECT count(*) FROM deleted_resources) FROM address_books WHERE id = $1`, bookID).
			Scan(&state.ctag, &state.syncToken, &state.tombs); err != nil {
			t.Fatalf("read address book: %v", err)
		}
		return state
	}
	collation := func() string {
		t.Helper()
		var name string
		if err := pool.QueryRow(`SELECT attcollation::regcollation::text FROM pg_attribute WHERE attrelid = 'contacts'::regclass AND attname = 'display_name'`).
			Scan(&name); err != nil {
			t.Fatalf("read display_name collation: %v", err)
		}
		return name
	}

	before, beforeBook, beforeCollation := contacts(), book(), collation()
	for run := 1; run <= 2; run++ {
		applyV130Migration(t, pool)
		after := contacts()
		for uid, name := range names {
			want := name
			if name != nil && len(*name) > maxDisplayNameOctets {
				// What a write of the card stores (parseVCardFields).
				if cut := truncateUTF8(*name, maxDisplayNameOctets); strings.TrimSpace(cut) != "" {
					want = &cut
				} else {
					want = nil
				}
			}
			got := after[uid]
			if got.displayName.Valid != (want != nil) || (want != nil && got.displayName.String != *want) {
				t.Errorf("run %d: %s display_name = %q (%d octets, set %t), want %v", run, uid,
					got.displayName.String, len(got.displayName.String), got.displayName.Valid, want != nil)
			}
			if got.rawVCard != before[uid].rawVCard || got.etag != before[uid].etag || !got.lastModified.Equal(before[uid].lastModified) {
				t.Errorf("run %d: %s card, ETag or last_modified changed", run, uid)
			}
		}
		if afterBook := book(); afterBook != beforeBook {
			t.Errorf("run %d: the address book moved from %+v to %+v", run, beforeBook, afterBook)
		}
		var disabled string
		if err := pool.QueryRow(`
SELECT COALESCE(string_agg(t.tgname, ', '), '')
FROM pg_trigger t
JOIN pg_class c ON c.oid = t.tgrelid
WHERE NOT t.tgisinternal
  AND c.relnamespace = current_schema()::regnamespace
  AND t.tgenabled <> 'O'`).Scan(&disabled); err != nil {
			t.Fatalf("read trigger states: %v", err)
		}
		if disabled != "" {
			t.Errorf("run %d: the upgrade leaves triggers disabled: %s", run, disabled)
		}
	}
	if after := collation(); after != beforeCollation {
		t.Errorf("the upgrade moved display_name from collation %s to %s", beforeCollation, after)
	}

	var indexed bool
	if err := pool.QueryRow(`SELECT to_regclass('idx_contacts_list_order') IS NOT NULL`).Scan(&indexed); err != nil {
		t.Fatalf("read index: %v", err)
	}
	if !indexed {
		t.Error("the upgrade did not build idx_contacts_list_order")
	}
}
