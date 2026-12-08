package dav

import (
	"net/http"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

func TestRFC6352_QueryFilters(t *testing.T) {
	runCardQueries(t, []cardQueryCase{
		{
			name: "Section8_6_QuerySupportsStandardVCard4PropertiesInFilters",
			contacts: map[string]*store.Contact{
				"5:alice": {
					AddressBookID: 5,
					UID:           "alice",
					ResourceName:  "alice",
					RawVCard: buildVCard(
						"4.0",
						"UID:alice",
						"FN:Alice Adams",
						"PRODID:-//CalCard Tests//CardDAV Filter Regression//EN",
					),
					ETag:         "etag-a",
					LastModified: store.Now(),
				},
			},
			depth: "1",
			body: addressbookQuery(getetagAndAddressDataProp,
				`<card:filter><card:prop-filter name="PRODID"><card:text-match collation="i;unicode-casemap" match-type="contains">CardDAV Filter Regression</card:text-match></card:prop-filter></card:filter>`),
			why:        "RFC 6352 Sections 8.6 and 10.5: standard vCard 4.0 filter properties like PRODID must be accepted",
			wantStatus: http.StatusMultiStatus,
			wantIn:     []string{"alice.vcf"},
		},
		{
			name:    "Section10_5_3_IsNotDefinedFilter",
			depth:   "1",
			body:    addressbookQuery(getetagProp, `<card:filter><card:prop-filter name="NICKNAME"><card:is-not-defined/></card:prop-filter></card:filter>`),
			why:     "RFC 6352 Section 10.5.3: is-not-defined matches exactly the resources lacking NICKNAME",
			wantIn:  []string{"bob.vcf"},
			wantOut: []string{"alice.vcf", "carol.vcf"},
		},
		{
			name: "Section10_5_2_ParamFilter",
			contacts: map[string]*store.Contact{
				"5:home": {AddressBookID: 5, UID: "home", RawVCard: buildVCard("3.0", "UID:home", "FN:Home Contact", "EMAIL;TYPE=HOME:home@example.com"), ETag: "etag-home", LastModified: store.Now()},
				"5:work": {AddressBookID: 5, UID: "work", RawVCard: buildVCard("3.0", "UID:work", "FN:Work Contact", "EMAIL;TYPE=WORK:work@example.com"), ETag: "etag-work", LastModified: store.Now()},
			},
			depth: "1",
			body: addressbookQuery(getetagProp,
				`<card:filter><card:prop-filter name="EMAIL"><card:param-filter name="TYPE"><card:text-match collation="i;unicode-casemap" match-type="equals">HOME</card:text-match></card:param-filter></card:prop-filter></card:filter>`),
			why:     "RFC 6352 Section 10.5.2: param-filter matches exactly the resources whose parameter values match",
			wantIn:  []string{"home.vcf"},
			wantOut: []string{"work.vcf"},
		},
		{
			name: "Section10_5_2_ParamFilterIsNotDefined",
			contacts: map[string]*store.Contact{
				"5:typed":   {AddressBookID: 5, UID: "typed", RawVCard: buildVCard("3.0", "UID:typed", "FN:Typed Contact", "EMAIL;TYPE=HOME:typed@example.com"), ETag: "etag-typed", LastModified: store.Now()},
				"5:untyped": {AddressBookID: 5, UID: "untyped", RawVCard: buildVCard("3.0", "UID:untyped", "FN:Untyped Contact", "EMAIL:untyped@example.com"), ETag: "etag-untyped", LastModified: store.Now()},
			},
			depth: "1",
			body: addressbookQuery(getetagProp,
				`<card:filter><card:prop-filter name="EMAIL"><card:param-filter name="TYPE"><card:is-not-defined/></card:param-filter></card:prop-filter></card:filter>`),
			why:     "RFC 6352 Sections 10.5.2 and 10.5.3: param-filter is-not-defined matches exactly the resources lacking TYPE",
			wantIn:  []string{"untyped.vcf"},
			wantOut: []string{"/dav/addressbooks/5/typed.vcf"},
		},
		{
			name:    "Section10_5_4_NegateCondition",
			depth:   "1",
			body:    propTextMatchQuery("FN", `collation="i;unicode-casemap" match-type="contains" negate-condition="yes"`, "Bob"),
			why:     "RFC 6352 Section 10.5.4: negate-condition=yes should invert the text-match result",
			wantOut: []string{"bob.vcf"},
		},
		{
			name:             "Section8_5_UnsupportedInvalidPropertyFilterFails",
			depth:            "1",
			body:             propTextMatchQuery("INVALID-NOT-STANDARD", `collation="i;unicode-casemap" match-type="contains"`, "foo"),
			wantStatus:       http.StatusBadRequest,
			wantPrecondition: "supported-filter",
		},
		{
			name:  "Section8_5_UnsupportedParamFilterFailsWithSupportedFilter",
			depth: "1",
			body: addressbookQuery(getetagProp,
				`<card:filter><card:prop-filter name="EMAIL"><card:param-filter name="INVALID-PARAM"><card:text-match collation="i;unicode-casemap" match-type="contains">home</card:text-match></card:param-filter></card:prop-filter></card:filter>`),
			wantStatus:       http.StatusBadRequest,
			wantPrecondition: "supported-filter",
		},
		{
			name: "Section8_5_XPropertyFilterWorks",
			contacts: map[string]*store.Contact{
				"5:x-prop-user": {AddressBookID: 5, UID: "x-prop-user", ResourceName: "x-prop-user", RawVCard: buildVCard("3.0", "UID:x-prop-user", "FN:X-Prop User", "X-CUSTOM-FIELD:special-value"), ETag: "etag-xp", LastModified: store.Now()},
				"5:no-x-prop":   {AddressBookID: 5, UID: "no-x-prop", ResourceName: "no-x-prop", RawVCard: buildVCard("3.0", "UID:no-x-prop", "FN:No X-Prop", "TEL:555-1234"), ETag: "etag-nxp", LastModified: store.Now()},
			},
			depth:      "1",
			body:       propTextMatchQuery("X-CUSTOM-FIELD", `collation="i;unicode-casemap" match-type="contains"`, "special"),
			why:        "RFC 6352 Section 8.5: an X-property filter matches exactly the contacts defining it",
			wantStatus: http.StatusMultiStatus,
			wantIn:     []string{"x-prop-user.vcf"},
			wantOut:    []string{"no-x-prop.vcf"},
		},
	})

	aliceOrBob := func(testAttr string) string {
		return addressbookQuery(getetagProp, `<card:filter`+testAttr+`>
  <card:prop-filter name="FN"><card:text-match collation="i;unicode-casemap" match-type="contains">Alice</card:text-match></card:prop-filter>
  <card:prop-filter name="EMAIL"><card:text-match collation="i;unicode-casemap" match-type="contains">bob@example.com</card:text-match></card:prop-filter>
</card:filter>`)
	}
	runCardQuerySteps(t, "Section10_5_FilterTestAttributeAnyOfAndAllOf", nil,
		cardQueryCase{
			depth:   "1",
			body:    aliceOrBob(""),
			why:     "RFC 6352 Section 10.5: a filter without test defaults to anyof",
			wantIn:  []string{"alice.vcf", "bob.vcf"},
			wantOut: []string{"carol.vcf"},
		},
		cardQueryCase{
			depth:  "1",
			body:   aliceOrBob(` test="anyof"`),
			why:    "RFC 6352 Section 10.5: filter test=anyof matches resources satisfying either prop-filter",
			wantIn: []string{"alice.vcf", "bob.vcf"},
		},
		cardQueryCase{
			depth:   "1",
			body:    aliceOrBob(` test="allof"`),
			why:     "RFC 6352 Section 10.5: filter test=allof requires all prop-filters to match",
			wantOut: []string{"alice.vcf", "bob.vcf", "carol.vcf"},
		},
	)

	runCardQuerySteps(t, "Section10_5_1_GroupPrefixedPropertyFilterMatching",
		map[string]*store.Contact{
			"5:grouped-a": {AddressBookID: 5, UID: "grouped-a", RawVCard: buildVCard("3.0", "UID:grouped-a", "FN:Grouped A", "X-ABC.TEL:111"), ETag: "etag-grouped-a", LastModified: store.Now()},
			"5:grouped-b": {AddressBookID: 5, UID: "grouped-b", RawVCard: buildVCard("3.0", "UID:grouped-b", "FN:Grouped B", "X-DEF.TEL:111"), ETag: "etag-grouped-b", LastModified: store.Now()},
			"5:plain":     {AddressBookID: 5, UID: "plain", RawVCard: buildVCard("3.0", "UID:plain", "FN:Plain", "TEL:111"), ETag: "etag-plain", LastModified: store.Now()},
		},
		cardQueryCase{
			depth:  "1",
			body:   propTextMatchQuery("TEL", `collation="i;unicode-casemap" match-type="equals"`, "111"),
			why:    "RFC 6352 Section 10.5.1: an ungrouped prop-filter name must match grouped and ungrouped properties",
			wantIn: []string{"grouped-a.vcf", "grouped-b.vcf", "plain.vcf"},
		},
		cardQueryCase{
			depth:   "1",
			body:    propTextMatchQuery("X-ABC.TEL", `collation="i;unicode-casemap" match-type="equals"`, "111"),
			why:     "RFC 6352 Section 10.5.1: an exact grouped prop-filter matches only the same group prefix",
			wantIn:  []string{"grouped-a.vcf"},
			wantOut: []string{"grouped-b.vcf", "plain.vcf"},
		},
	)
	paramQuery := func(matchType, value string) string {
		return addressbookQuery(getetagProp, `<card:filter><card:prop-filter name="EMAIL"><card:param-filter name="TYPE"><card:text-match collation="i;unicode-casemap" match-type="`+matchType+`">`+value+`</card:text-match></card:param-filter></card:prop-filter></card:filter>`)
	}
	runCardQuerySteps(t, "Section10_5_QuotedParameterValuesAreOneToken",
		map[string]*store.Contact{
			"5:quoted": {AddressBookID: 5, UID: "quoted", ETag: "etag-quoted", LastModified: store.Now(), RawVCard: buildVCard("3.0", "UID:quoted", "FN:Quoted", `TEL;ALTID="a:b";TYPE="work":555-0100`, `EMAIL;ALTID="x;TYPE=home";TYPE=work:q@example.com`)},
		},
		cardQueryCase{
			depth:      "1",
			body:       propTextMatchQuery("TEL", `collation="i;unicode-casemap" match-type="equals"`, "555-0100"),
			why:        "RFC 6350 Section 3.3: a colon inside a quoted parameter value does not end the property name and parameters",
			wantStatus: http.StatusMultiStatus,
			wantIn:     []string{"quoted.vcf"},
		},
		cardQueryCase{
			depth:      "1",
			body:       paramQuery("equals", "work"),
			why:        "RFC 6352 Section 10.5.2: a quoted parameter value is matched without its quotes",
			wantStatus: http.StatusMultiStatus,
			wantIn:     []string{"quoted.vcf"},
		},
		cardQueryCase{
			depth:      "1",
			body:       paramQuery("contains", "home"),
			why:        "RFC 6350 Section 3.3: a semicolon inside a quoted parameter value does not start another parameter",
			wantStatus: http.StatusMultiStatus,
			wantOut:    []string{"quoted.vcf"},
		},
	)
}
