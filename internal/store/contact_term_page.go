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
// ListMetadataForBookPageAfterWithTerms, $4 holding the LIKE patterns of the
// terms of several characters and $5 a bracket expression of the
// one-character ones, or the empty string. Under the C collation lower() maps
// the 26 ASCII capitals alone, whatever the database's locale: lower() under a
// Turkish ctype would lower I to a dotless i, and a body holding "IVAN" would
// no longer contain "iv". COLLATE "C" also makes LIKE and the regular
// expressions compare characters as written.
//
// A one-character term is non-ASCII, so unfolding and lowercasing, which only
// remove or map ASCII characters, cannot change whether a body holds it: the
// raw body is searched for all of them in one pass.
const contactBodyHoldsTerm = `(lower(` + contactUnfoldedBody + `) LIKE ANY ($4::text[])
	OR ($5 <> '' AND raw_vcard COLLATE "C" ~ $5))`

// contactUnfoldedBody is the body with its line breaks and folds read as
// ical.UnfoldLines reads them: CRLF, then a bare CR, as LF, then each LF
// followed by a space or tab dropped with that one character. Every value a
// CardDAV filter tests is a substring of it.
const contactUnfoldedBody = `regexp_replace(replace(replace(raw_vcard COLLATE "C", chr(13) || chr(10), chr(10)), chr(13), chr(10)), '\n[ \t]', '', 'g')`

// ListMetadataForBookPageAfterWithTerms reads the page
// ListMetadataForBookPageAfter reads, marking each contact whose body,
// unfolded and with its ASCII letters lowercased, contains one of terms with
// theirs lowercased (contactBodyHoldsTerm).
func (r *contactRepo) ListMetadataForBookPageAfterWithTerms(ctx context.Context, addressBookID, afterID int64, limit int, terms []string) ([]ContactTermRow, error) {
	if limit <= 0 {
		return []ContactTermRow{}, nil
	}
	patterns, characters := contactTermPatterns(terms)
	defer observeDB(ctx, "contacts.list_metadata_for_book_page_after_with_terms")()
	return queryMembers(ctx, r.pool, contactTermPageQuery, scanContactTermRow, addressBookID, afterID, limit, pq.Array(patterns), characters)
}

// contactTermPageQuery judges the bodies of the page's rows alone: the page
// is cut in a subquery the planner cannot flatten, since a plan sorting a
// sequential scan would otherwise judge every row of the book below the sort.
const contactTermPageQuery = `SELECT id, address_book_id, uid, resource_name, body_size, etag, last_modified, ` + contactBodyHoldsTerm + `
FROM (SELECT ` + contactMetadataColumns + `, raw_vcard FROM contacts
	WHERE address_book_id=$1 AND (address_book_id, id) > ($1, $2) ORDER BY address_book_id ASC, id ASC LIMIT $3
) AS page (id, address_book_id, uid, resource_name, body_size, etag, last_modified, raw_vcard)
ORDER BY id ASC`

// contactTermPatterns splits terms into the LIKE patterns of those of several
// characters, their ASCII letters lowercased, and a bracket expression of the
// non-ASCII characters that are terms on their own, or the empty string.
// A non-ASCII character is literal inside a bracket expression, whose
// metacharacters are all ASCII.
func contactTermPatterns(terms []string) (patterns []string, characters string) {
	patterns = make([]string, 0, len(terms))
	var bracket strings.Builder
	for _, term := range terms {
		if r, size := utf8.DecodeRuneInString(term); size == len(term) && r >= utf8.RuneSelf && r != utf8.RuneError {
			bracket.WriteString(term)
			continue
		}
		patterns = append(patterns, "%"+likeEscape(asciiLower(term))+"%")
	}
	if bracket.Len() == 0 {
		return patterns, ""
	}
	return patterns, "[" + bracket.String() + "]"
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
