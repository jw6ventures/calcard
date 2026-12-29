package dav

import (
	"encoding/xml"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/jw6ventures/calcard/internal/config"
	"github.com/jw6ventures/calcard/internal/store"
	"golang.org/x/text/cases"
)

// prefilterCorpusCard is one card of the corpus the addressbook-query
// pre-filter is checked against.
type prefilterCorpusCard struct {
	name string
	body string
}

// prefilterCorpus covers what a pre-filter could get wrong: several FN and
// EMAIL properties, group prefixes, lines folded inside the searched text
// with each fold and line-break spelling, escaped characters in values
// compared unescaped and as stored (escapedSearches), the LIKE
// metacharacters, names whose Unicode case folding holds ASCII letters the
// name does not (sharp s, dotted capital I, KELVIN SIGN, LONG S, ligatures, j
// with caron), other non-ASCII names, blank and missing names.
var prefilterCorpus = []prefilterCorpusCard{
	{"alice", buildVCard("3.0", "UID:alice", "FN:Alice Smith", "N:Smith;Alice;;;", "EMAIL;TYPE=WORK:alice@work.example", "EMAIL;TYPE=HOME:a.smith@home.example", "TEL;TYPE=CELL:+1 555 0100")},
	{"bob", buildVCard("3.0", "UID:bob", "FN:Robert Jones", "FN:Bob Jones", "NICKNAME:Bobby", "EMAIL:bob@example.test")},
	{"grouped", buildVCard("3.0", "UID:grouped", "item1.FN:Grouped Name", "item1.EMAIL;TYPE=INTERNET:grouped@example.test", "item1.X-ABLabel:Office")},
	{"folded", buildVCard("3.0", "UID:folded", "FN:Zebu\r\n lon Quixote", "NOTE:A note folded with a tab\r\n\tinside it")},
	{"lf", "BEGIN:VCARD\nVERSION:3.0\nUID:lf\nFN:Linefeed Ma\n rtha\nEMAIL:mar\n\ttha@example.test\nEND:VCARD\n"},
	{"cr", "BEGIN:VCARD\rVERSION:3.0\rUID:cr\rFN:Carriage Ret\r urn\rEND:VCARD\r"},
	{"escaped", buildVCard("3.0", "UID:escaped", `FN:Smith\, John`, `NOTE:first\nsecond\\third`, `ORG:Back\\slash Inc.`)},
	{"metachars", buildVCard("3.0", "UID:metachars", "FN:100% Real_Name", "EMAIL:under_score@example.test")},
	{"sharp-s", buildVCard("3.0", "UID:sharp-s", "FN:Straße Müller", "EMAIL:mueller@example.test")},
	{"capital-sharp-s", buildVCard("3.0", "UID:capital-sharp-s", "FN:GROẞE")},
	{"dotted-i", buildVCard("3.0", "UID:dotted-i", "FN:İstanbul Kebap")},
	{"kelvin", buildVCard("3.0", "UID:temperature-sign", "FN:\u212Aelvin Lord")},
	{"long-s", buildVCard("3.0", "UID:long-s", "FN:Joſeph Bloggs")},
	{"ligatures", buildVCard("3.0", "UID:ligatures", "FN:\uFB01sh \uFB02ower")},
	{"caron", buildVCard("3.0", "UID:caron", "FN:\u01F0ohn Caron")},
	{"accented", buildVCard("3.0", "UID:accented", "FN:José Álvarez", "NICKNAME:Pepe")},
	{"greek", buildVCard("3.0", "UID:greek", "FN:ΟΔΥΣΣΕΥΣ", "NICKNAME:Οδυσσεύς")},
	{"turkish", buildVCard("3.0", "UID:turkish", "FN:IVAN PETROV", "ORG:ıvır Zıvır")},
	{"blank-fn", buildVCard("3.0", "UID:blank-fn", "FN:   ", "N:Blank;;;;", "EMAIL:blank@example.test")},
	{"empty-fn", buildVCard("3.0", "UID:empty-fn", "FN:", "ORG:Empty Name Org")},
	{"no-fn", buildVCard("3.0", "UID:no-fn", "N:Nameless;Nora;;;", "ORG:Nora Org")},
	{"params", buildVCard("3.0", "UID:params", `FN;LANGUAGE=en:Param Paula`, `EMAIL;TYPE="work,pref":paula@example.test`, "TEL;TYPE=WORK:+1 555 0199")},
	{"x-prop", buildVCard("3.0", "UID:x-prop", "FN:Xavier", "X-SPOUSE:Zebulon Partner")},
	{"escaped-text", buildVCard("3.0", "UID:escaped-text", `FN:Smith\, John`, `ORG:Acme\, Inc.;R&D`, `NOTE:line one\nline two\; end`, `URL:http\://example.test/a`, `X-SPOUSE:Doe\, Jane`)},
	{"escaped-value-type", buildVCard("4.0", "UID:escaped-value-type", `FN;VALUE=uri:Roe\, Jane`, `BDAY;VALUE=text:circa 1800\, maybe`, `X-SPOUSE;VALUE=uri:Poe\, Jane`)},
	{"escaped-grouped", buildVCard("3.0", "UID:escaped-grouped", `item1.FN:Grouped\, Name`, `item1.URL:http\://grouped.test/`)},
	{"escaped-letter", buildVCard("3.0", "UID:escaped-letter", `FN:Sm\ith`, `NOTE:upper\Nbreak`)},
	{"escaped-parameter", buildVCard("3.0", "UID:escaped-parameter", `FN;LANGUAGE=en\:Param\, Pat`)},
	{"escaped-last", buildVCard("3.0", "UID:escaped-last", `FN:Lone\, End\`, `NOTE:next line`)},
	{"escaped-last-space", buildVCard("3.0", "UID:escaped-last-space", `FN:Trimmed\, End\ `, `NOTE:next line`)},
	{"escaped-fold-crlf", buildVCard("3.0", "UID:escaped-fold-crlf", "FN:Folded\\\r\n , Crlf")},
	{"escaped-fold-lf", "BEGIN:VCARD\nVERSION:3.0\nUID:escaped-fold-lf\nFN:Folded\\\n\t, Lf\nEND:VCARD\n"},
	{"escaped-fold-cr", "BEGIN:VCARD\rVERSION:3.0\rUID:escaped-fold-cr\rFN:Folded\\\r , Cr\rEND:VCARD\r"},
}

// escapedSearch is a search of one property for text, and whether each match
// type, un-negated, finds the corpus card named card by it.
type escapedSearch struct {
	card, prop, text                       string
	contains, equals, startsWith, endsWith bool
}

// escapedSearches are searches told apart by whether the value compared is
// unescaped.
var escapedSearches = []escapedSearch{
	{"escaped-text", "FN", `Smith, John`, true, true, true, true},
	{"escaped-text", "FN", `Smith\, John`, false, false, false, false},
	{"escaped-text", "ORG", `Acme, Inc.`, true, false, true, false},
	{"escaped-text", "ORG", `Acme, Inc.;R&D`, true, true, true, true},
	{"escaped-text", "NOTE", `two; end`, true, false, false, true},
	{"escaped-text", "NOTE", "one\nline", true, false, false, false},
	{"escaped-text", "NOTE", `\`, false, false, false, false},
	{"escaped-text", "NOTE", `nline`, false, false, false, false},
	{"escaped-text", "URL", `http\://`, true, false, true, false},
	{"escaped-text", "URL", `http://`, false, false, false, false},
	{"escaped-text", "X-SPOUSE", `Doe, Jane`, true, true, true, true},
	{"escaped-value-type", "BDAY", `1800, maybe`, true, false, false, true},
	{"escaped-value-type", "FN", `Roe, Jane`, false, false, false, false},
	{"escaped-value-type", "FN", `Roe\, Jane`, true, true, true, true},
	{"escaped-value-type", "X-SPOUSE", `Poe, Jane`, false, false, false, false},
	{"escaped-value-type", "X-SPOUSE", `Poe\, Jane`, true, true, true, true},
	{"escaped-grouped", "FN", `Grouped, Name`, true, true, true, true},
	{"escaped-grouped", "ITEM1.FN", `Grouped, Name`, true, true, true, true},
	{"escaped-grouped", "URL", `http\://`, true, false, true, false},
	{"escaped-grouped", "ITEM1.URL", `http://`, false, false, false, false},
	{"escaped-letter", "FN", `smith`, true, true, true, true},
	{"escaped-letter", "NOTE", "upper\nbreak", true, true, true, true},
	{"escaped-parameter", "FN", `Param, Pat`, true, true, true, true},
	{"escaped", "ORG", `back\slash`, true, false, true, false},
	{"escaped", "ORG", `back\\slash`, false, false, false, false},
	{"escaped", "ORG", `back\`, true, false, true, false},
	{"escaped-last", "FN", `Lone, End\`, true, true, true, true},
	{"escaped-last", "FN", `\`, true, false, false, true},
	{"escaped-last-space", "FN", `Trimmed, End\`, true, true, true, true},
	{"escaped-fold-crlf", "FN", `Folded, Crlf`, true, true, true, true},
	{"escaped-fold-lf", "FN", `Folded, Lf`, true, true, true, true},
	{"escaped-fold-cr", "FN", `Folded, Cr`, true, true, true, true},
}

// escapedSearchFilter is one filter of an escapedSearch and whether it matches
// the search's card.
type escapedSearchFilter struct {
	xml     string
	negated bool
	matches bool
}

// filters is the search under every match type and collation, negated and not.
func (s escapedSearch) filters() []escapedSearchFilter {
	var text strings.Builder
	if err := xml.EscapeText(&text, []byte(s.text)); err != nil {
		panic(err)
	}
	var filters []escapedSearchFilter
	for _, matchType := range []struct {
		name    string
		matches bool
	}{{"contains", s.contains}, {"equals", s.equals}, {"starts-with", s.startsWith}, {"ends-with", s.endsWith}} {
		for _, collation := range []string{"i;ascii-casemap", "i;unicode-casemap"} {
			for _, negate := range []string{"no", "yes"} {
				filters = append(filters, escapedSearchFilter{
					xml: fmt.Sprintf(`<C:filter><C:prop-filter name="%s"><C:text-match collation="%s" match-type="%s" negate-condition="%s">%s</C:text-match></C:prop-filter></C:filter>`,
						s.prop, collation, matchType.name, negate, text.String()),
					negated: negate == "yes",
					matches: matchType.matches != (negate == "yes"),
				})
			}
		}
	}
	return filters
}

// prefilterFilters is every filter shape the pre-filter decides on: each
// match type and collation, negation, is-not-defined, a prop-filter without
// a text-match, param-filters under anyof and allof, filter-level anyof and
// allof mixing pushable and unpushable prop-filters, grouped and extension
// names, and needles that are empty, blank, non-ASCII, escaped or LIKE
// metacharacters.
var prefilterFilters = func() []string {
	textMatch := func(name, attrs, text string) string {
		return `<C:prop-filter name="` + name + `"><C:text-match` + attrs + `>` + text + `</C:text-match></C:prop-filter>`
	}
	var filters []string
	for _, needle := range []string{
		"zebulon", "zebu", "smith", "SMITH", "jones", "bob", "strasse", "STRASSE", "straße", "grosse", "istanbul", "i̇stanbul",
		"kelvin", "KELVIN", "\u212Aelvin", "joseph", "fish", "fi", "flower", "john", "j", "%", "_", `\`, "100% real", "real_name",
		`smith\,`, "smith,", "ivan", "iv", "IV", "ıv", "martha", "carriage return", "return", "ΣΕΥΣ", "οδυσσευς", "josé", "jose",
		"", "   ", "a", "e",
	} {
		for _, attrs := range []string{
			``,
			` collation="i;unicode-casemap"`,
			` collation="i;ascii-casemap"`,
			` match-type="equals"`,
			` match-type="starts-with"`,
			` match-type="ends-with" collation="i;ascii-casemap"`,
			` negate-condition="yes"`,
		} {
			filters = append(filters, textMatch("FN", attrs, needle))
		}
	}
	for _, name := range []string{"EMAIL", "NICKNAME", "TEL", "ORG", "NOTE", "ITEM1.FN", "ITEM1.EMAIL", "X-SPOUSE"} {
		for _, needle := range []string{"example", "WORK", "bob", "555", "zebulon", "second", `\n`, "under_score", "ıvır", "office"} {
			filters = append(filters, textMatch(name, ``, needle))
		}
	}
	filters = append(filters,
		`<C:prop-filter name="FN"><C:is-not-defined/></C:prop-filter>`,
		`<C:prop-filter name="FN"/>`,
		`<C:prop-filter name="EMAIL"><C:param-filter name="TYPE"><C:text-match>work</C:text-match></C:param-filter></C:prop-filter>`,
		`<C:prop-filter name="EMAIL" test="anyof"><C:text-match>zebulon</C:text-match><C:param-filter name="TYPE"><C:text-match>home</C:text-match></C:param-filter></C:prop-filter>`,
		`<C:prop-filter name="EMAIL" test="allof"><C:text-match>example</C:text-match><C:param-filter name="TYPE"><C:text-match>home</C:text-match></C:param-filter></C:prop-filter>`,
		`<C:prop-filter name="EMAIL" test="allof"><C:text-match>example</C:text-match><C:param-filter name="TYPE"><C:is-not-defined/></C:param-filter></C:prop-filter>`,
		`<C:prop-filter name="FN" test="allof"><C:text-match negate-condition="yes">jones</C:text-match><C:param-filter name="LANGUAGE"><C:text-match>en</C:text-match></C:param-filter></C:prop-filter>`,
	)
	// Several text-matches in one prop-filter, in both orders under each test.
	for _, pair := range [][2]string{
		{`<C:text-match>smith</C:text-match>`, `<C:text-match>zebulon</C:text-match>`},
		{`<C:text-match>john</C:text-match>`, `<C:text-match>smith</C:text-match>`},
		{`<C:text-match>smith</C:text-match>`, `<C:text-match negate-condition="yes">john</C:text-match>`},
		{`<C:text-match>smith</C:text-match>`, `<C:text-match>josé</C:text-match>`},
		{`<C:text-match>zebulon</C:text-match>`, `<C:text-match></C:text-match>`},
		{`<C:text-match>zebulon</C:text-match>`, `<C:param-filter name="LANGUAGE"><C:is-not-defined/></C:param-filter>`},
	} {
		for _, test := range []string{"", ` test="anyof"`, ` test="allof"`} {
			filters = append(filters,
				`<C:prop-filter name="FN"`+test+`>`+pair[0]+pair[1]+`</C:prop-filter>`,
				`<C:prop-filter name="FN"`+test+`>`+pair[1]+pair[0]+`</C:prop-filter>`,
			)
		}
	}
	anyOf := func(prop ...string) string { return `<C:filter test="anyof">` + strings.Join(prop, "") + `</C:filter>` }
	allOf := func(prop ...string) string { return `<C:filter test="allof">` + strings.Join(prop, "") + `</C:filter>` }
	wrapped := make([]string, 0, len(filters)+16)
	for _, filter := range filters {
		wrapped = append(wrapped, `<C:filter>`+filter+`</C:filter>`)
	}
	apple := func(needle string) string {
		var props []string
		for _, name := range []string{"FN", "EMAIL", "NICKNAME", "TEL"} {
			props = append(props, textMatch(name, ` collation="i;unicode-casemap" match-type="contains"`, needle))
		}
		return anyOf(props...)
	}
	for _, search := range escapedSearches {
		for _, filter := range search.filters() {
			wrapped = append(wrapped, filter.xml)
		}
	}
	return append(wrapped,
		apple("jo"), apple("bob"), apple("555"), apple("strasse"), apple("josé"), apple("kel"),
		anyOf(textMatch("FN", ``, "zebulon"), `<C:prop-filter name="EMAIL"><C:is-not-defined/></C:prop-filter>`),
		anyOf(textMatch("FN", ``, "zebulon"), textMatch("FN", ` negate-condition="yes"`, "a")),
		anyOf(textMatch("FN", ``, "zebulon"), textMatch("NOTE", ``, "")),
		anyOf(textMatch("FN", ``, "zebulon"), textMatch("NICKNAME", ``, "οδυσσευς")),
		anyOf(textMatch("FN", ` collation="i;ascii-casemap"`, "ZEBULON"), textMatch("X-SPOUSE", ``, "partner")),
		allOf(textMatch("FN", ``, "jones"), `<C:prop-filter name="EMAIL"><C:is-not-defined/></C:prop-filter>`),
		allOf(`<C:prop-filter name="EMAIL"><C:is-not-defined/></C:prop-filter>`, textMatch("ORG", ``, "nora")),
		allOf(textMatch("FN", ` negate-condition="yes"`, "z"), textMatch("EMAIL", ``, "example")),
		allOf(textMatch("FN", ``, "ΣΕΥΣ"), textMatch("NICKNAME", ``, "οδυσσευς")),
		allOf(`<C:prop-filter name="TEL"/>`, textMatch("EMAIL", ``, "paula")),
	)
}()

// prefilterQuery is the addressbook-query of one filter, asking for each
// match's entity tag and address data.
func prefilterQuery(filter string) string {
	return `<C:addressbook-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/><C:address-data/></D:prop>` +
		filter + `</C:addressbook-query>`
}

// decodePrefilterFilter decodes and prepares one prefilterFilters filter as
// the REPORT decodes it.
func decodePrefilterFilter(t *testing.T, filterXML string) *cardFilter {
	t.Helper()
	var filter cardFilter
	declared := strings.Replace(filterXML, "<C:filter", `<C:filter xmlns:C="urn:ietf:params:xml:ns:carddav"`, 1)
	if err := xml.Unmarshal([]byte(declared), &filter); err != nil {
		t.Fatalf("decode filter %s: %v", filterXML, err)
	}
	prepareCardFilter(&filter)
	return &filter
}

// exactCardMatches is the oracle: the hrefs, in the book's order, of the
// cards the in-memory filter matches when it judges every card.
func exactCardMatches(t *testing.T, filterXML string, cards []store.Contact, href func(store.Contact) string) []string {
	t.Helper()
	filter := decodePrefilterFilter(t, filterXML)
	if len(filter.PropFilter) == 0 {
		t.Fatalf("filter %s decoded without prop-filters", filterXML)
	}
	var hrefs []string
	for _, card := range cards {
		matched, err := contactMatchesCardFilter(t.Context(), card, filter)
		if err != nil {
			t.Fatal(err)
		}
		if matched {
			hrefs = append(hrefs, href(card))
		}
	}
	return hrefs
}

// checkPrefilterAgainstExactFilter runs every prefilterFilters query as user
// against the address book at bookHref, which holds cards (in id order), and
// fails where the answer differs from the in-memory filter judging every
// card. It returns how many queries the store pre-filtered.
func checkPrefilterAgainstExactFilter(t *testing.T, h http.Handler, user *store.User, bookHref string, cards []store.Contact) (pushed int) {
	t.Helper()
	href := func(card store.Contact) string { return bookHref + contactResourceName(card) + ".vcf" }
	for _, filterXML := range prefilterFilters {
		want := exactCardMatches(t, filterXML, cards, href)
		rr := serveDirectAs(h, user, "REPORT", bookHref, "1", prefilterQuery(filterXML))
		if rr.Code != http.StatusMultiStatus {
			t.Errorf("filter %s: status %d: %s", filterXML, rr.Code, rr.Body.String())
			continue
		}
		ms, err := parseMultistatus(rr.Body.Bytes())
		if err != nil {
			t.Errorf("filter %s: %v", filterXML, err)
			continue
		}
		if got := ms.hrefs(); !slices.Equal(got, want) {
			t.Errorf("filter %s answered %v, the exact filter over the whole book %v", filterXML, got, want)
		}
		if _, ok := cardFilterBodyTerms(decodePrefilterFilter(t, filterXML)); ok {
			pushed++
		}
	}
	return pushed
}

func newPrefilterFakeServer(cards []prefilterCorpusCard) (*DavServer, *fakeContactRepo, []store.Contact) {
	books := &fakeAddressBookRepo{books: map[int64]*store.AddressBook{
		3: {ID: 3, UserID: roundTripOwner.ID, Name: "Contacts", CTag: 1, UpdatedAt: store.Now()},
	}}
	contacts := &fakeContactRepo{contacts: map[string]*store.Contact{}}
	stored := make([]store.Contact, len(cards))
	for i, card := range cards {
		stored[i] = store.Contact{ID: int64(i + 1), AddressBookID: 3, UID: card.name, ResourceName: card.name, RawVCard: card.body, ETag: "etag-" + card.name}
		contact := stored[i]
		contacts.contacts[contacts.key(3, card.name)] = &contact
	}
	return &DavServer{store: &store.Store{AddressBooks: books, Contacts: contacts}}, contacts, stored
}

// Every filter answers what the in-memory filter answers judging every card
// of the book, whatever the store's term pre-filter passed over.
func TestAddressBookQueryPrefilterAnswersTheExactFilter(t *testing.T) {
	h, contacts, cards := newPrefilterFakeServer(prefilterCorpus)
	pushed := checkPrefilterAgainstExactFilter(t, h, roundTripOwner, syncRemovalBookMembers, cards)
	if pushed == 0 || contacts.termPageLookupCount == 0 {
		t.Fatalf("no query was pre-filtered (pushed=%d, term pages=%d); the corpus checks nothing", pushed, contacts.termPageLookupCount)
	}
}

// A text-match is applied to the text a TEXT value represents and to any other
// value as stored, and one that is not negated is pre-filtered either way.
func TestTextMatchComparesTheUnescapedTextOfTextValues(t *testing.T) {
	bodies := make(map[string]string, len(prefilterCorpus))
	for _, card := range prefilterCorpus {
		bodies[card.name] = card.body
	}
	for _, search := range escapedSearches {
		body, ok := bodies[search.card]
		if !ok {
			t.Fatalf("the corpus holds no card %s", search.card)
		}
		for _, tc := range search.filters() {
			filter := decodePrefilterFilter(t, tc.xml)
			if got, err := contactMatchesCardFilter(t.Context(), store.Contact{RawVCard: body}, filter); err != nil || got != tc.matches {
				t.Errorf("%s matches %s = %t, %v, want %t", tc.xml, search.card, got, err, tc.matches)
			}
			if terms, ok := cardFilterBodyTerms(filter); ok == tc.negated {
				t.Errorf("%s pre-filters by %q, %t, want %t", tc.xml, terms, ok, !tc.negated)
			}
		}
	}
}

// The in-memory store marks no card PostgreSQL would not: a body without a
// backslash is searched only as stored, so a term ending in one is not found
// there by the rest of it.
func TestFakeTermPageSearchesUnescapedTextOnlyOfEscapedBodies(t *testing.T) {
	for _, tc := range []struct {
		fn, term string
		want     bool
	}{
		{`FN:Smith John`, `john\`, false},
		{`FN:Smith\, John\`, `smith, john\`, true},
	} {
		_, contacts, _ := newPrefilterFakeServer([]prefilterCorpusCard{{"card", buildVCard("3.0", "UID:card", tc.fn)}})
		rows, err := contacts.ListMetadataForBookPageAfterWithTerms(t.Context(), 3, 0, 1, []string{tc.term})
		if err != nil || len(rows) != 1 {
			t.Fatalf("read %+v, %v, want the one card", rows, err)
		}
		if rows[0].MayHoldTerm != tc.want {
			t.Errorf("%s with term %q: MayHoldTerm = %t, want %t", tc.fn, tc.term, rows[0].MayHoldTerm, tc.want)
		}
	}
}

// Every property a filter may name is classified as TEXT or not; one added to
// supportedCardDAVFilterProps has to be added here too.
func TestEveryFilterPropertyIsClassifiedAsTextOrNot(t *testing.T) {
	text := []string{"ADR", "CATEGORIES", "EMAIL", "FN", "GENDER", "KIND", "N", "NICKNAME", "NOTE", "ORG", "PRODID", "ROLE", "TEL", "TITLE", "TZ", "UID", "XML"}
	notText := []string{"ANNIVERSARY", "BDAY", "CALADRURI", "CALURI", "CLIENTPIDMAP", "FBURL", "GEO", "IMPP", "KEY", "LANG", "LOGO", "MEMBER", "PHOTO", "RELATED", "REV", "SOUND", "SOURCE", "URL"}
	classified := nameSet(slices.Concat(text, notText)...)
	if !maps.Equal(classified, supportedCardDAVFilterProps) || len(classified) != len(text)+len(notText) {
		t.Errorf("classified properties %v are not each of the supported ones %v once", classified, supportedCardDAVFilterProps)
	}
	check := func(name string, params map[string][]string, want bool) {
		t.Helper()
		if got := isCardTextProperty(&vcardProperty{Name: name, Params: params}); got != want {
			t.Errorf("%s with parameters %v is TEXT = %t, want %t", name, params, got, want)
		}
	}
	for _, group := range []struct {
		names []string
		text  bool
	}{{append(text, "X-SPOUSE"), true}, {notText, false}} {
		for _, name := range group.names {
			for _, name := range []string{name, "ITEM1." + name} {
				check(name, nil, group.text)
				check(name, map[string][]string{"TYPE": {"TEXT"}}, group.text)
				check(name, map[string][]string{"VALUE": {"Text"}}, true)
				check(name, map[string][]string{"VALUE": {"uri"}}, false)
			}
		}
	}
}

// RFC 6352 §10.5.1: a prop-filter's test combines every text-match it holds,
// whatever their order, and the terms its pre-filter sends the store
// constrain no more than that: any one text-match of allof does, and all of
// anyof's together, unless one can match a card holding no term.
func TestPropFilterCombinesEveryTextMatch(t *testing.T) {
	const alice, zed, notAlice, notZed = `<C:text-match>alice</C:text-match>`, `<C:text-match>zed</C:text-match>`,
		`<C:text-match negate-condition="yes">alice</C:text-match>`, `<C:text-match negate-condition="yes">zed</C:text-match>`
	card := store.Contact{RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice Smith")}
	for _, tc := range []struct {
		test, first, second string
		matches, prefilters bool
	}{
		{"allof", alice, zed, false, true},
		{"anyof", alice, zed, true, true},
		{"allof", alice, `<C:text-match>smith</C:text-match>`, true, true},
		{"allof", alice, notZed, true, true},
		{"allof", alice, notAlice, false, true},
		{"anyof", zed, notAlice, false, false},
		{"anyof", zed, notZed, true, false},
	} {
		for _, matches := range []string{tc.first + tc.second, tc.second + tc.first} {
			filterXML := `<C:filter><C:prop-filter name="FN" test="` + tc.test + `">` + matches + `</C:prop-filter></C:filter>`
			filter := decodePrefilterFilter(t, filterXML)
			if got, err := contactMatchesCardFilter(t.Context(), card, filter); err != nil || got != tc.matches {
				t.Errorf("%s matches = %t, %v, want %t", filterXML, got, err, tc.matches)
			}
			if terms, ok := cardFilterBodyTerms(filter); ok != tc.prefilters {
				t.Errorf("%s pre-filters by %q, %t, want %t", filterXML, terms, ok, tc.prefilters)
			}
		}
	}
}

// The corpus exercises the folds a pre-filter must not lose: each of these
// searches matches its card only through Unicode case folding or a fold of
// the stored line.
func TestPrefilterCorpusMatchesThroughFolding(t *testing.T) {
	_, _, cards := newPrefilterFakeServer(prefilterCorpus)
	href := func(card store.Contact) string { return contactResourceName(card) }
	for needle, card := range map[string]string{
		"strasse": "sharp-s", "grosse": "capital-sharp-s", "i̇stanbul": "dotted-i", "kelvin": "kelvin", "joseph": "long-s",
		"fish": "ligatures", "j": "caron", "zebulon": "folded", "martha": "lf", "carriage return": "cr",
	} {
		filter := `<C:filter><C:prop-filter name="FN"><C:text-match collation="i;unicode-casemap">` + needle + `</C:text-match></C:prop-filter></C:filter>`
		if got := exactCardMatches(t, filter, cards, href); !slices.Contains(got, card) {
			t.Errorf("FN contains %q matches %v, want %s among them", needle, got, card)
		}
	}
}

// selectiveSearchCards is a book of 300 cards no FN search for zebulon
// matches, beside the one card it does match (folded), one holding zebulon in
// another property (x-prop), one holding a ligature that folds to "fl"
// (ligatures), whose l a folded value could lend to zebulon, and one holding
// KELVIN SIGN (kelvin), whose fold k it could not.
func selectiveSearchCards() []prefilterCorpusCard {
	var cards []prefilterCorpusCard
	for _, card := range prefilterCorpus {
		switch card.name {
		case "folded", "x-prop", "ligatures", "kelvin":
			cards = append(cards, card)
		}
	}
	for i := range 300 {
		name := fmt.Sprintf("filler-%d", i)
		cards = append(cards, prefilterCorpusCard{name, buildVCard("3.0", "UID:"+name, fmt.Sprintf("FN:Person %d", i), "EMAIL:person@example.test", "NOTE:Met at the conference")})
	}
	return cards
}

// selectiveSearchQuery is the FN search selectiveSearchCards is built for.
var selectiveSearchQuery = prefilterQuery(`<C:filter><C:prop-filter name="FN"><C:text-match collation="i;unicode-casemap" match-type="contains">zebulon</C:text-match></C:prop-filter></C:filter>`)

// selectiveSearchBodies is how many bodies selectiveSearchQuery may read of
// selectiveSearchCards: folded, x-prop and ligatures.
const selectiveSearchBodies = 3

// A selective search reads the bodies of the cards that may match, not of
// every card in the book.
func TestAddressBookQueryTextMatchReadsOnlyCandidateBodies(t *testing.T) {
	cards := selectiveSearchCards()
	h, contacts, _ := newPrefilterFakeServer(cards)
	counting := &bodyCountingContacts{ContactRepository: contacts}
	h.store.Contacts = counting

	rr := serveDirectAs(h, roundTripOwner, "REPORT", syncRemovalBookMembers, "1", selectiveSearchQuery)
	decodeMultistatus(t, rr).assertHrefs(t, syncRemovalBookMembers+"folded.vcf")
	if got := counting.bodies.Load(); got != selectiveSearchBodies {
		t.Errorf("search read %d bodies of a %d-card book, want %d", got, len(cards), selectiveSearchBodies)
	}
}

// unicodeFoldsIntoASCII is exactly the non-ASCII characters whose case
// folding holds an ASCII character or nothing, and every ASCII character
// folds to its lowercase form: the facts textMatchBodyTerms rests on.
func TestUnicodeFoldsIntoASCIIIsComplete(t *testing.T) {
	fold := cases.Fold()
	var want []string
	for r := rune(0); r <= utf8.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		folded := fold.String(string(r))
		if r < utf8.RuneSelf {
			if lower := strings.ToLower(string(r)); folded != lower {
				t.Errorf("ASCII %q folds to %q, want %q", r, folded, lower)
			}
			continue
		}
		if folded == "" || !isNonASCII(folded) {
			want = append(want, string(r))
		}
	}
	if !slices.Equal(unicodeFoldsIntoASCII, want) {
		t.Errorf("unicodeFoldsIntoASCII = %q, want %q", unicodeFoldsIntoASCII, want)
	}
}

func isNonASCII(s string) bool {
	for i := range len(s) {
		if s[i] < utf8.RuneSelf {
			return false
		}
	}
	return true
}

// Case folding maps one character at a time, so a string folds to the
// concatenation of its characters' folds; the pre-filter's argument from
// single characters to whole values rests on it. It is checked over the
// corpus and over every pair of the characters folding into ASCII, the
// combining diacritical marks, final and capital sigma, ASCII and Latin-1.
func TestCaseFoldingIsCharacterByCharacter(t *testing.T) {
	fold := cases.Fold()
	foldsApart := func(s string) string {
		var perRune strings.Builder
		for _, r := range s {
			perRune.WriteString(fold.String(string(r)))
		}
		return perRune.String()
	}
	for _, card := range prefilterCorpus {
		if whole, apart := fold.String(card.body), foldsApart(card.body); whole != apart {
			t.Errorf("%s folds to %q whole, %q character by character", card.name, whole, apart)
		}
	}
	chars := slices.Clone(unicodeFoldsIntoASCII)
	for _, span := range [][2]rune{{0x20, 0x7E}, {0xA0, 0xFF}, {0x0300, 0x036F}, {0x03A3, 0x03A3}, {0x03C2, 0x03C3}, {0x0130, 0x0131}} {
		for r := span[0]; r <= span[1]; r++ {
			chars = append(chars, string(r))
		}
	}
	for _, a := range chars {
		for _, b := range chars {
			if whole, apart := fold.String(a+b), foldsApart(a+b); whole != apart {
				t.Errorf("%q folds to %q whole, %q character by character", a+b, whole, apart)
			}
		}
	}
}

func TestCardFilterBodyTerms(t *testing.T) {
	tests := []struct {
		name   string
		filter string
		want   []string // nil: no pre-filter
	}{
		{"unicode contains", `<C:prop-filter name="FN"><C:text-match>Zeb</C:text-match></C:prop-filter>`, []string{"zeb"}},
		{"folds to ASCII", `<C:prop-filter name="FN"><C:text-match>Straße</C:text-match></C:prop-filter>`,
			[]string{"strasse", "\u00DF", "\u017F", "\u1E97", "\u1E9A", "\u1E9E", "\uFB05", "\uFB06"}},
		{"characters lending letters", `<C:prop-filter name="FN"><C:text-match>Kfi</C:text-match></C:prop-filter>`,
			[]string{"kfi", "\u0130", "\u212A", "\uFB00", "\uFB01", "\uFB02", "\uFB03", "\uFB04"}},
		{"anyof unions and dedupes", `<C:prop-filter name="FN"><C:text-match>zeb</C:text-match></C:prop-filter><C:prop-filter name="NICKNAME"><C:text-match>ZEB</C:text-match></C:prop-filter>`, []string{"zeb"}},
		{"ascii-casemap keeps non-ASCII", `<C:prop-filter name="FN"><C:text-match collation="i;ascii-casemap">josé</C:text-match></C:prop-filter>`, []string{"JOSé"}},
		{"text a value may escape", `<C:prop-filter name="FN"><C:text-match collation="i;ascii-casemap">Smith, John</C:text-match></C:prop-filter>`, []string{"SMITH, JOHN"}},
		{"line break", "<C:prop-filter name=\"NOTE\"><C:text-match collation=\"i;ascii-casemap\">one\nline</C:text-match></C:prop-filter>", []string{"ONE\nLINE"}},
		{"backslash", `<C:prop-filter name="URL"><C:text-match collation="i;ascii-casemap">http\:</C:text-match></C:prop-filter>`, []string{`HTTP\:`}},
		{"unicode non-ASCII", `<C:prop-filter name="FN"><C:text-match>josé</C:text-match></C:prop-filter>`, nil},
		{"negated", `<C:prop-filter name="FN"><C:text-match negate-condition="yes">zeb</C:text-match></C:prop-filter>`, nil},
		{"empty text", `<C:prop-filter name="FN"><C:text-match>  </C:text-match></C:prop-filter>`, nil},
		{"is-not-defined", `<C:prop-filter name="FN"><C:is-not-defined/></C:prop-filter>`, nil},
		{"defined", `<C:prop-filter name="FN"/>`, nil},
		{"anyof param", `<C:prop-filter name="EMAIL"><C:text-match>zeb</C:text-match><C:param-filter name="TYPE"/></C:prop-filter>`, nil},
		{"allof param", `<C:prop-filter name="EMAIL" test="allof"><C:text-match collation="i;ascii-casemap">zeb</C:text-match><C:param-filter name="TYPE"/></C:prop-filter>`, []string{"ZEB"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var filter cardFilter
			if err := xml.Unmarshal([]byte(`<C:filter xmlns:C="urn:ietf:params:xml:ns:carddav">`+tc.filter+`</C:filter>`), &filter); err != nil {
				t.Fatal(err)
			}
			prepareCardFilter(&filter)
			got, ok := cardFilterBodyTerms(&filter)
			want := slices.Clone(tc.want)
			slices.Sort(want)
			if ok != (tc.want != nil) || !slices.Equal(got, want) {
				t.Errorf("terms = %q, %v; want %q", got, ok, want)
			}
		})
	}
}

// rowBudgetCase is a candidate-row budget over a book of so many cards
// (rowBudgetCards).
type rowBudgetCase struct {
	name     string
	budget   int
	contacts int
}

// rowBudgetCases bound the scan inside the first card, inside a page, at a
// page with the book ending there or going on, and across several pages.
var rowBudgetCases = []rowBudgetCase{
	{name: "budget of one", budget: 1, contacts: 5},
	{name: "budget under a page", budget: 100, contacts: 300},
	{name: "budget of a page, book of a page", budget: multistatusPageSize, contacts: multistatusPageSize},
	{name: "budget of a page, book past it", budget: multistatusPageSize, contacts: multistatusPageSize + 1},
	{name: "budget across pages", budget: 600, contacts: 700},
	{name: "book under the budget", budget: 600, contacts: 520},
}

// rowBudgetCards is a book of n large cards, every third one named Zebulon,
// as selectiveSearchQuery searches for.
func rowBudgetCards(n int) []prefilterCorpusCard {
	note := "NOTE:" + strings.Repeat("a long note ", 512)
	cards := make([]prefilterCorpusCard, n)
	for i := range cards {
		name := fmt.Sprintf("card-%04d", i)
		fn := fmt.Sprintf("FN:Person %d", i)
		if i%3 == 0 {
			fn = fmt.Sprintf("FN:Zebulon %d", i)
		}
		cards[i] = prefilterCorpusCard{name, buildVCard("3.0", "UID:"+name, fn, note)}
	}
	return cards
}

// checkRowBudgetAnswer checks that selectiveSearchQuery answered the Zebulon
// cards among the first budget cards of the book, in order, and the §8.6.2
// marker exactly when the book holds more cards than the budget.
func checkRowBudgetAnswer(t *testing.T, rr *httptest.ResponseRecorder, bookHref string, tc rowBudgetCase) {
	t.Helper()
	ms := decodeMultistatus(t, rr)
	var want []string
	for i := range min(tc.budget, tc.contacts) {
		if i%3 == 0 {
			want = append(want, bookHref+fmt.Sprintf("card-%04d.vcf", i))
		}
	}
	truncated := tc.contacts > tc.budget
	if truncated {
		assertTruncationMarker(t, ms, bookHref)
		want = append(want, bookHref)
	} else {
		assertNoTruncationMarker(t, ms)
	}
	got := make([]string, 0, len(ms.Responses))
	for _, resp := range ms.Responses {
		got = append(got, strings.Join(resp.Hrefs, " "))
	}
	if !slices.Equal(got, want) {
		t.Fatalf("answered %d responses %v, want %d: %v", len(got), got, len(want), want)
	}
}

func rowBudgetConfig(budget int) *config.Config {
	cfg := &config.Config{}
	cfg.DAV.MaxMultistatusResponses = defaultMaxMultistatusResponses
	cfg.DAV.MaxMultistatusBytes = 64 << 20
	cfg.DAV.MaxReportCandidateRows = budget
	return cfg
}

// The term pre-filter judges no body past the candidate-row budget: a budget
// cut inside a page asks the store for what is left of it alone, and whether
// the book goes on past the budget is learned from metadata. The answer is
// the same as judging every card the budget allows, and truncates as it does.
func TestAddressBookQueryPrefilterJudgesNoBodyPastTheRowBudget(t *testing.T) {
	for _, tc := range rowBudgetCases {
		t.Run(tc.name, func(t *testing.T) {
			h, contacts, _ := newPrefilterFakeServer(rowBudgetCards(tc.contacts))
			h = NewDavServer(Options{Config: rowBudgetConfig(tc.budget), Store: &store.Store{
				AddressBooks:     h.store.AddressBooks,
				Contacts:         contacts,
				DeletedResources: &fakeDeletedResourceRepo{},
			}})

			rr := serveDirectAs(h, roundTripOwner, "REPORT", syncRemovalBookMembers, "1", selectiveSearchQuery)
			checkRowBudgetAnswer(t, rr, syncRemovalBookMembers, tc)
			if contacts.termPageLookupCount == 0 {
				t.Fatal("the query was not pre-filtered")
			}
			if allowed := min(tc.budget, tc.contacts); contacts.termRowsJudged > allowed {
				t.Errorf("the pre-filter judged %d bodies, want at most the %d the budget allows", contacts.termRowsJudged, allowed)
			}
		})
	}
}
