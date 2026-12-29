package store

import (
	"context"
	"strings"
	"unicode/utf8"

	"github.com/lib/pq"
)

// ContactTermRow is a contact of a metadata page, read as
// ListMetadataForBookPageAfter reads it, and whether its body may hold one of
// the terms the read looked for.
type ContactTermRow struct {
	Contact
	MayHoldTerm bool
}

// contactBodyHoldsTerm tests a contact's body for the terms of
// ListMetadataForBookPageAfterWithTerms, whose contactTermPatterns are $4
// (stored), $5 (unescaped) and $6 (characters). Under the C collation lower()
// maps the 26 ASCII capitals alone, whatever the database's locale: lower()
// under a Turkish ctype would lower I to a dotless i, and a body holding
// "IVAN" would no longer contain "iv". COLLATE "C" also makes LIKE and the
// regular expressions compare characters as written.
//
// A value compared as stored is a substring of contactUnfoldedBody, and one
// compared unescaped is, but for its line breaks and a last lone backslash, a
// substring of contactUnescapedBody; which of the two a property's value is
// the store does not know, so either holding a term marks the contact. A body
// without a backslash has no escapes, and is not searched twice.
//
// A one-character term is non-ASCII, so unfolding, unescaping and lowercasing,
// which only remove or map ASCII characters, cannot change whether a body
// holds it: the raw body is searched for all of them in one pass.
const contactBodyHoldsTerm = `(lower(` + contactUnfoldedBody + `) LIKE ANY ($4::text[])
	OR (strpos(raw_vcard COLLATE "C", chr(92)) > 0 AND lower(` + contactUnescapedBody + `) LIKE ANY ($5::text[]))
	OR ($6 <> '' AND raw_vcard COLLATE "C" ~ $6))`

// contactUnfoldedBody is the body with its line breaks and folds read as
// ical.UnfoldLines reads them: CRLF, then a bare CR, as LF, then each LF
// followed by a space or tab dropped with that one character. Every value a
// CardDAV filter tests as stored is a substring of it.
const contactUnfoldedBody = `regexp_replace(replace(replace(raw_vcard COLLATE "C", chr(13) || chr(10), chr(10)), chr(13), chr(10)), '\n[ \t]', '', 'g')`

// contactUnescapedBody is contactUnfoldedBody with each backslash dropped that
// escapes the character after it, read in one pass from left to right as
// vcard.UnescapeText reads a value, except that an escaped line break is left
// as the letter n (or N) it is spelled with. Unescaping the whole body agrees
// with unescaping each value of it: an escape never spans a line break, and
// the colon before a value is no backslash, so no escape begins before a value
// and ends inside it.
const contactUnescapedBody = `regexp_replace(` + contactUnfoldedBody + `, '\\([^\n])', '\1', 'g')`

// ListMetadataForBookPageAfterWithTerms reads the page
// ListMetadataForBookPageAfter reads, marking each contact whose body,
// unfolded and with its ASCII letters lowercased, contains one of terms with
// theirs lowercased, either as stored or with its escapes undone
// (contactBodyHoldsTerm).
func (r *contactRepo) ListMetadataForBookPageAfterWithTerms(ctx context.Context, addressBookID, afterID int64, limit int, terms []string) ([]ContactTermRow, error) {
	if limit <= 0 {
		return []ContactTermRow{}, nil
	}
	patterns := newContactTermPatterns(terms)
	defer observeDB(ctx, "contacts.list_metadata_for_book_page_after_with_terms")()
	return queryMembers(ctx, r.pool, contactTermPageQuery, scanContactTermRow, addressBookID, afterID, limit,
		pq.Array(patterns.stored), pq.Array(patterns.unescaped), patterns.characters)
}

// contactTermPageQuery judges the bodies of the page's rows alone: the page
// is cut in a subquery the planner cannot flatten, since a plan sorting a
// sequential scan would otherwise judge every row of the book below the sort.
const contactTermPageQuery = `SELECT id, address_book_id, uid, resource_name, body_size, etag, last_modified, ` + contactBodyHoldsTerm + `
FROM (SELECT ` + contactMetadataColumns + `, raw_vcard FROM contacts
	WHERE address_book_id=$1 AND (address_book_id, id) > ($1, $2) ORDER BY address_book_id ASC, id ASC LIMIT $3
) AS page (id, address_book_id, uid, resource_name, body_size, etag, last_modified, raw_vcard)
ORDER BY id ASC`

// contactTermPatterns are the terms of a read in the forms
// contactBodyHoldsTerm tests: LIKE patterns of the terms of several characters
// or of one ASCII character, their ASCII letters lowercased, and a bracket
// expression of the non-ASCII characters that are terms on their own.
type contactTermPatterns struct {
	stored     []string // for contactUnfoldedBody
	unescaped  []string // for contactUnescapedBody
	characters string   // for the raw body; empty without such terms
}

// newContactTermPatterns sorts terms into their patterns. A non-ASCII character
// is literal inside a bracket expression, whose metacharacters are all ASCII.
func newContactTermPatterns(terms []string) contactTermPatterns {
	patterns := contactTermPatterns{stored: make([]string, 0, len(terms)), unescaped: make([]string, 0, len(terms))}
	var bracket strings.Builder
	for _, term := range terms {
		if r, size := utf8.DecodeRuneInString(term); size == len(term) && r >= utf8.RuneSelf && r != utf8.RuneError {
			bracket.WriteString(term)
			continue
		}
		term = asciiLower(term)
		patterns.stored = append(patterns.stored, likeContains(term))
		if unescaped := unescapedBodyTerm(term); unescaped != "" {
			patterns.unescaped = append(patterns.unescaped, likeContains(unescaped))
		}
	}
	if bracket.Len() > 0 {
		patterns.characters = "[" + bracket.String() + "]"
	}
	return patterns
}

// unescapedBodyTerm is what contactUnescapedBody, lowercased, holds where an
// unescaped value holds the lowercased term. A line break of the value is the
// letter n there. A last backslash of the term is left out, as it may be the
// lone one ending the value, which the body can lack: a filter trims the white
// space ending a line before unescaping its value, so the backslash of a value
// stored as "a\ " escapes nothing in the value and a space in the body. It is
// empty for a lone backslash, which an unescaped value holds only if the
// stored one does.
func unescapedBodyTerm(term string) string {
	return strings.ReplaceAll(strings.TrimSuffix(term, `\`), "\n", "n")
}

func likeContains(text string) string {
	return "%" + likeEscape(text) + "%"
}

func scanContactTermRow(scan rowScanner) (ContactTermRow, error) {
	var row ContactTermRow
	c := &row.Contact
	err := scan(&c.ID, &c.AddressBookID, &c.UID, &c.ResourceName, &c.BodySize, &c.ETag, &c.LastModified, &row.MayHoldTerm)
	return row, err
}

// asciiLower lowercases the ASCII letters of s and leaves every other byte as
// it is.
func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
}
