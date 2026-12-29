package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/vcard"
	"github.com/lib/pq"
)

// ListMetadataForBookPageAfterWithTerms marks a contact by whether its body,
// unfolded as vcard.ContentLines unfolds it and with its ASCII letters
// lowercased, contains a term lowercased the same way, as stored or with its
// escapes undone -- nothing more: every fold spelling unfolds, a line break
// that is no fold does not, LIKE's metacharacters are matched as written, and
// no non-ASCII letter is folded, whatever the database's locale would make of
// it.
func TestPostgres_ContactTermPageMatchesTheUnfoldedASCIILowercasedBody(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx := t.Context()
	tests := []struct {
		body  string
		terms []string
		want  bool
	}{
		{"FN:Zebu\r\n lon", []string{"zebulon"}, true},
		{"FN:Zebu\r\n\tlon", []string{"zebulon"}, true},
		{"FN:Zebu\n lon", []string{"zebulon"}, true},
		{"FN:Zebu\r lon", []string{"zebulon"}, true},
		{"FN:Zebu\r\n  lon", []string{"zebulon"}, false},
		{"FN:Zebu\r\n  lon", []string{"zebu lon"}, true},
		{"FN:Zebu\r\nlon", []string{"zebulon"}, false},
		{"FN:A\n\n\tB", []string{"ab"}, false},
		{"FN:A\n\n\tB", []string{"a\nb"}, true},
		{"FN:A\n \n B", []string{"ab"}, true},
		{"FN:ZEBULON", []string{"ZeBuLoN"}, true},
		{"FN:IVAN", []string{"ivan"}, true},
		{"FN:İvan", []string{"ivan"}, false},
		{"FN:ıvan", []string{"ivan"}, false},
		{"FN:\u212Aelvin", []string{"kelvin"}, false},
		{"FN:\u212Aelvin", []string{"\u212A"}, true},
		{"FN:Straße", []string{"strasse"}, false},
		{"FN:Straße", []string{"STRAßE"}, true},
		{"FN:100% Real_Name", []string{"100% real", "zzz"}, true},
		{"FN:Plain Name", []string{"%", "_", `\`}, false},
		{"FN:Plain Name", []string{"pl%e"}, false},
		{`FN:Back\\slash`, []string{`k\\s`}, true},
		{"FN:Alice", []string{"zzz", "yyy"}, false},
		{"FN:Alice", nil, false},
		{"FN:Plain\r\n \u212A", []string{"zzz", "\u212A"}, true},
		{"FN:Plain Name", []string{"\u212A", "\u00DF", "\uFB01"}, false},
		{"FN:Stra\u00DFe", []string{"\u212A", "\u00DF"}, true},
		{"FN:Kurt", []string{"k"}, true},
		{"FN:Kurt", []string{"K", "\u00DF"}, true},
		{`FN:Smith\, John`, []string{"Smith, John"}, true},
		{`FN:Smith\, John`, []string{`Smith\, John`}, true},
		{`FN:Smith\, John`, []string{"Smith John"}, false},
		{`FN:Sm\ith`, []string{"smith"}, true},
		{`FN:Stra\ße\, 1`, []string{"straße, 1"}, true},
		{`FN:100\%\, sure`, []string{"100%, sure"}, true},
		{`FN:1000\, sure`, []string{"100%, sure"}, false},
		{`URL:http\://example.test/`, []string{`http\://`}, true},
		{`NOTE:line one\nline two`, []string{"one\nline"}, true},
		{`NOTE:line one\Nline two`, []string{"one\nline"}, true},
		{`NOTE:line one\, line two`, []string{"one\nline"}, false},
		{`ORG:Back\\slash`, []string{`back\slash`}, true},
		{`ORG:Back\\, slash`, []string{`back\, slash`}, true},
		{`ORG:Back\\\, slash`, []string{`back\, slash`}, true},
		{`ORG:Back\\nslash`, []string{`back\nslash`}, true},
		{`FN:Lone\, End\`, []string{`lone, end\`}, true},
		{`FN:Lone\, End\` + "\r\nNOTE:next", []string{"endnote"}, false},
		{`FN:Trimmed\, End\ `, []string{`trimmed, end\`}, true},
		{`FN:Smith\, John`, []string{`zzz\`}, false},
		{"FN:Smith John", []string{`\`}, false},
		{"FN:Smith John", []string{`john\`}, false},
		{"FN:Smith\\\r\n , John", []string{"smith, john"}, true},
		{"FN:Smith\\\n , John", []string{"smith, john"}, true},
		{"FN:Smith\\\r\t, John", []string{"smith, john"}, true},
	}
	ids := make([]int64, len(tests))
	for i, tc := range tests {
		uid := fmt.Sprintf("case-%02d", i)
		contact, err := f.s.Contacts.Upsert(ctx, Contact{AddressBookID: f.bookID, UID: uid, RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\n" + tc.body + "\r\nEND:VCARD\r\n", ETag: "etag-" + uid})
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = contact.ID
	}
	for i, tc := range tests {
		rows, err := f.s.Contacts.ListMetadataForBookPageAfterWithTerms(ctx, f.bookID, ids[i]-1, 1, tc.terms)
		if err != nil {
			t.Fatalf("%q with %q: %v", tc.body, tc.terms, err)
		}
		if len(rows) != 1 || rows[0].ID != ids[i] {
			t.Fatalf("%q with %q read %+v, want contact %d", tc.body, tc.terms, rows, ids[i])
		}
		if rows[0].MayHoldTerm != tc.want {
			t.Errorf("body %q with terms %q: MayHoldTerm = %v, want %v", tc.body, tc.terms, rows[0].MayHoldTerm, tc.want)
		}
	}
}

// The read returns every row of the page ListMetadataForBookPageAfter reads,
// in the same keyset order and with the same metadata, marked or not.
func TestPostgres_ContactTermPageReadsEveryRowOfThePage(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx := t.Context()
	for i := range 7 {
		uid := fmt.Sprintf("member-%d", i)
		fn := "Nobody"
		if i%3 == 0 {
			fn = "Somebody"
		}
		if _, err := f.s.Contacts.Upsert(ctx, Contact{AddressBookID: f.bookID, UID: uid, RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:" + fn + "\r\nEND:VCARD\r\n", ETag: "etag-" + uid}); err != nil {
			t.Fatal(err)
		}
	}
	otherBook, err := f.s.AddressBooks.Create(ctx, AddressBook{UserID: f.userID, Name: "Other"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.Contacts.Upsert(ctx, Contact{AddressBookID: otherBook.ID, UID: "elsewhere", RawVCard: "BEGIN:VCARD\r\nFN:Somebody\r\nEND:VCARD\r\n", ETag: "e"}); err != nil {
		t.Fatal(err)
	}
	afterID, marked := int64(0), 0
	for {
		want, err := f.s.Contacts.ListMetadataForBookPageAfter(ctx, f.bookID, afterID, 3)
		if err != nil {
			t.Fatal(err)
		}
		got, err := f.s.Contacts.ListMetadataForBookPageAfterWithTerms(ctx, f.bookID, afterID, 3, []string{"somebody"})
		if err != nil {
			t.Fatal(err)
		}
		if len(got) != len(want) {
			t.Fatalf("page after %d = %d rows, want %d", afterID, len(got), len(want))
		}
		for i := range got {
			g, w := got[i].Contact, want[i]
			if g.ID != w.ID || g.AddressBookID != w.AddressBookID || g.UID != w.UID || g.ResourceName != w.ResourceName ||
				g.BodySize != w.BodySize || g.ETag != w.ETag || !g.LastModified.Equal(w.LastModified) || g.RawVCard != "" {
				t.Fatalf("page after %d row %d = %+v, want %+v", afterID, i, got[i].Contact, want[i])
			}
			if got[i].MayHoldTerm {
				marked++
			}
		}
		if len(want) < 3 {
			break
		}
		afterID = want[len(want)-1].ID
	}
	if marked != 3 {
		t.Errorf("%d contacts marked, want the 3 named Somebody", marked)
	}
}

// A term page judges the bodies of the rows it returns and no others, so a
// caller bounding the limit by its row budget bounds the bodies PostgreSQL
// unfolds and searches: under the index plan, and under a sort of a
// sequential scan, which the planner picks for a small or unanalyzed table
// and which, judging below the sort, would judge every row of the book.
func TestPostgres_ContactTermPageJudgesOnlyTheRowsItReturns(t *testing.T) {
	pool := newPostgresPool(t)
	s := New(pool)
	ctx := t.Context()
	user, err := s.Users.UpsertOAuthUser(ctx, "terms", "terms@example.test", "Terms", "Test")
	if err != nil {
		t.Fatal(err)
	}
	book, err := s.AddressBooks.Create(ctx, AddressBook{UserID: user.ID, Name: "Terms"})
	if err != nil {
		t.Fatal(err)
	}
	note := strings.Repeat("a long note ", 8<<10)
	for i := range 12 {
		uid := fmt.Sprintf("large-%02d", i)
		if _, err := s.Contacts.Upsert(ctx, Contact{AddressBookID: book.ID, UID: uid, RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:" + uid + "\r\nNOTE:" + note + "\r\nEND:VCARD\r\n", ETag: "etag-" + uid}); err != nil {
			t.Fatal(err)
		}
	}
	for _, plan := range []struct {
		name     string
		settings []string
	}{
		{name: "index scan"},
		{name: "sorted sequential scan", settings: []string{"enable_indexscan = off", "enable_indexonlyscan = off", "enable_bitmapscan = off"}},
	} {
		for _, limit := range []int{1, 5} {
			judged := contactTermRowsJudged(t, pool, plan.settings, book.ID, limit)
			if judged == 0 || judged > float64(limit) {
				t.Errorf("%s, limit %d: the term match judged %v rows, want at most the %d returned", plan.name, limit, judged, limit)
			}
		}
	}
}

// contactTermRowsJudged runs contactTermPageQuery for the first limit rows
// of the book under EXPLAIN ANALYZE, with settings set, and reports the most
// rows any plan node carrying the term match passed on.
func contactTermRowsJudged(t *testing.T, pool *sql.DB, settings []string, bookID int64, limit int) float64 {
	t.Helper()
	ctx := t.Context()
	tx, err := pool.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, setting := range settings {
		if _, err := tx.ExecContext(ctx, `SET LOCAL `+setting); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.ExecContext(ctx, `PREPARE term_page AS `+contactTermPageQuery); err != nil {
		t.Fatal(err)
	}
	defer tx.ExecContext(ctx, `DEALLOCATE term_page`)
	var raw []byte
	if err := tx.QueryRowContext(ctx, fmt.Sprintf(`EXPLAIN (ANALYZE, VERBOSE, TIMING OFF, COSTS OFF, FORMAT JSON) EXECUTE term_page(%d, 0, %d, '{%%zzz%%}', '{%%zzz%%}', '')`, bookID, limit)).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var plans []struct {
		Plan map[string]any `json:"Plan"`
	}
	if err := json.Unmarshal(raw, &plans); err != nil || len(plans) != 1 {
		t.Fatalf("decode plan: %v\n%s", err, raw)
	}
	var judged float64
	walkPlan(plans[0].Plan, func(node map[string]any) {
		output, _ := node["Output"].([]any)
		for _, column := range output {
			if expr, _ := column.(string); strings.Contains(expr, "regexp_replace") {
				rows, _ := node["Actual Rows"].(float64)
				loops, _ := node["Actual Loops"].(float64)
				judged = max(judged, rows*loops)
				return
			}
		}
	})
	return judged
}

// contactUnfoldedBody unfolds exactly as ical.UnfoldLines does: over every
// string of up to seven characters drawn from a letter, CR, LF, space and
// tab, it gives the unfolded lines joined by LF.
func TestPostgres_ContactUnfoldedBodyUnfoldsAsUnfoldLines(t *testing.T) {
	inputs := bodiesDrawnFrom([]string{"a", "\r", "\n", " ", "\t"}, 7)
	checkBodyExpression(t, contactUnfoldedBody, inputs, func(body string) string {
		return strings.Join(ical.UnfoldLines(body), "\n")
	})
}

// contactUnescapedBody unescapes each unfolded line exactly as
// vcard.UnescapeText does, but for spelling the line breaks that makes n: over
// every string of up to six characters drawn from both spellings of an escaped
// line break, a comma, a non-ASCII letter, a backslash, a line break and a
// space, it gives those lines joined by LF.
func TestPostgres_ContactUnescapedBodyUnescapesAsUnescapeText(t *testing.T) {
	inputs := bodiesDrawnFrom([]string{"n", "N", ",", "ß", `\`, "\n", " "}, 6)
	checkBodyExpression(t, `replace(`+contactUnescapedBody+`, 'N', 'n')`, inputs, func(body string) string {
		lines := ical.UnfoldLines(body)
		for i, line := range lines {
			lines[i] = strings.NewReplacer("\n", "n", "N", "n").Replace(vcard.UnescapeText(line))
		}
		return strings.Join(lines, "\n")
	})
}

// bodiesDrawnFrom is every string of up to length of chars, after a letter
// that keeps UnfoldLines from trimming leading whitespace, which the unfolding
// of a stored card, whose first line is BEGIN, never meets.
func bodiesDrawnFrom(chars []string, length int) []string {
	bodies := []string{"X"}
	frontier := bodies
	for range length {
		var next []string
		for _, prefix := range frontier {
			for _, c := range chars {
				next = append(next, prefix+c)
			}
		}
		bodies = append(bodies, next...)
		frontier = next
	}
	return bodies
}

// checkBodyExpression checks that the SQL expression over raw_vcard gives what
// want gives for each of inputs.
func checkBodyExpression(t *testing.T, expression string, inputs []string, want func(body string) string) {
	t.Helper()
	pool := newPostgresPool(t)
	rows, err := pool.QueryContext(t.Context(), `SELECT `+expression+` FROM unnest($1::text[]) WITH ORDINALITY AS u(raw_vcard, n) ORDER BY n`, pq.Array(inputs))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	i := 0
	for ; rows.Next(); i++ {
		var got string
		if err := rows.Scan(&got); err != nil {
			t.Fatal(err)
		}
		if expected := want(inputs[i]); got != expected {
			t.Fatalf("%q is read as %q, want %q", inputs[i], got, expected)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if i != len(inputs) {
		t.Fatalf("checked %d of %d inputs", i, len(inputs))
	}
}
