package dav

import (
	"net/http"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// addressDataOf asks for the alice contact with the given card:address-data
// selection inside DAV:prop.
func addressDataOf(selection string) string {
	return addressbookQuery(`<D:prop><card:address-data>`+selection+`</card:address-data></D:prop>`, uidEqualsFilter("alice"))
}

func TestRFC6352_QueryPartialRetrieval(t *testing.T) {
	runCardQueries(t, []cardQueryCase{
		{
			name:       "Section8_6_TopLevelAddressDataSelectionIsHonored",
			depth:      "1",
			body:       addressbookQuery(`<card:address-data><card:prop name="FN"/></card:address-data>`, uidEqualsFilter("alice")),
			why:        "RFC 6352 Sections 8.6 and 10.4: a top-level address-data returns exactly the requested vCard properties",
			wantStatus: http.StatusMultiStatus,
			wantIn:     []string{"FN:Alice Adams"},
			wantOut:    []string{"EMAIL:alice@example.com", "TEL:+1-555-0100"},
		},
		{
			name:             "Section8_6_RejectsUnsupportedRequestedAddressDataType",
			depth:            "1",
			body:             addressbookQuery(`<D:prop><card:address-data content-type="application/json" version="1.0"/></D:prop>`, anyFNFilter),
			wantStatus:       http.StatusUnsupportedMediaType,
			wantPrecondition: "supported-address-data",
		},
		{
			name:   "Section8_4_PartialRetrievalAllprop",
			depth:  "1",
			body:   addressDataOf(`<card:allprop/>`),
			why:    "RFC 6352 Section 8.4 and 10.4.1: card:allprop should return all vCard properties",
			wantIn: []string{"EMAIL:alice@example.com", "X-ABC-CUSTOM:custom-one"},
		},
		{
			name:    "Section8_4_SelectedPropertiesPartialRetrieval",
			depth:   "1",
			body:    addressDataOf(`<card:prop name="UID"/><card:prop name="FN"/>`),
			why:     "RFC 6352 Section 8.4 and 10.4.2: partial retrieval returns the selected properties and omits the rest",
			wantIn:  []string{"UID:alice", "FN:Alice Adams"},
			wantOut: []string{"EMAIL:alice@example.com"},
		},
		{
			name:    "Section10_4_2_NovalueSelection",
			depth:   "1",
			body:    addressDataOf(`<card:prop name="EMAIL" novalue="yes"/>`),
			why:     "RFC 6352 Section 10.4.2: novalue=yes returns the property name and suppresses its value",
			wantIn:  []string{"EMAIL:"},
			wantOut: []string{"EMAIL:alice@example.com"},
		},
		{
			name:   "Section8_5_NonStandardPropertySelection",
			depth:  "1",
			body:   addressDataOf(`<card:prop name="X-ABC-CUSTOM"/>`),
			why:    "RFC 6352 Section 8.5: servers MUST support non-standard property names in card:address-data selection",
			wantIn: []string{"X-ABC-CUSTOM:custom-one"},
		},
	})

	grouped := buildVCard(
		"3.0",
		"UID:grouped",
		"FN:Grouped Example",
		"TEL:222",
		"X-ABC.TEL:111",
		"X-DEF.TEL:333",
	)
	groupedSelection := func(prop string) string {
		return addressbookQuery(`<D:prop><card:address-data><card:prop name="`+prop+`"/></card:address-data></D:prop>`, uidEqualsFilter("grouped"))
	}
	runCardQuerySteps(t, "Section10_4_2_GroupPrefixedPropertySelection",
		map[string]*store.Contact{
			"5:grouped": {AddressBookID: 5, UID: "grouped", RawVCard: grouped, ETag: "etag-grouped", LastModified: store.Now()},
		},
		cardQueryCase{
			depth:  "1",
			body:   groupedSelection("TEL"),
			why:    "RFC 6352 Section 10.4.2: an ungrouped card:prop name must match grouped and ungrouped vCard properties",
			wantIn: []string{"TEL:222", "X-ABC.TEL:111", "X-DEF.TEL:333"},
		},
		cardQueryCase{
			depth:   "1",
			body:    groupedSelection("X-ABC.TEL"),
			why:     "RFC 6352 Section 10.4.2: an exact grouped card:prop name matches only the same group prefix",
			wantIn:  []string{"X-ABC.TEL:111"},
			wantOut: []string{"TEL:222", "X-DEF.TEL:333"},
		},
	)
}

func TestRFC6352_QuotedParametersSurviveNovalue(t *testing.T) {
	runCardQuerySteps(t, "Section10_4_2_QuotedParametersSurviveNovalue",
		map[string]*store.Contact{
			"5:quoted": {AddressBookID: 5, UID: "quoted", ETag: "etag-quoted", LastModified: store.Now(), RawVCard: buildVCard("3.0", "UID:quoted", "FN:Quoted", `TEL;ALTID="a:b";TYPE="work":555-0100`)},
		},
		cardQueryCase{
			depth:   "1",
			body:    addressbookQuery(`<D:prop><card:address-data><card:prop name="TEL" novalue="yes"/></card:address-data></D:prop>`, uidEqualsFilter("quoted")),
			why:     "RFC 6352 Section 10.4.2: novalue drops only the value, keeping a quoted parameter that holds a colon",
			wantIn:  []string{`TEL;ALTID="a:b";TYPE="work":`},
			wantOut: []string{"555-0100"},
		},
	)
}

func TestFilterVCardDataKeepsEveryVersionLine(t *testing.T) {
	for _, versionLine := range []string{"VERSION:3.0", "VERSION;X-A=1:3.0", "item1.VERSION:3.0", "version:3.0"} {
		raw := "BEGIN:VCARD\r\n" + versionLine + "\r\nUID:a\r\nFN:A\r\nEND:VCARD\r\n"
		got := filterVCardData(raw, &addressDataQuery{Prop: []addressDataProp{{Name: "FN"}}})
		if !strings.Contains(got, versionLine) || !strings.Contains(got, "FN:A") || strings.Contains(got, "UID:a") {
			t.Errorf("filterVCardData(%q) = %q, want the VERSION line and FN without UID", versionLine, got)
		}
	}
}
