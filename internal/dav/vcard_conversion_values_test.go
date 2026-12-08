package dav

import (
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/vcard"
)

// X-APPLE-OMIT-YEAR names the stand-in year Apple stores for a birthday with no
// year; a vCard 4.0 reader would show it as the birth year.
func TestConvertVCardVersionDropsTheAppleStandInYear(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "the stand-in year becomes a year-less date",
			target: "4.0",
			source: []string{"BDAY;X-APPLE-OMIT-YEAR=1604:1604-03-15"},
			want:   []string{"BDAY:--0315"},
		},
		{
			name:   "a real year is kept with its parameter",
			target: "4.0",
			source: []string{"BDAY;X-APPLE-OMIT-YEAR=1604:1990-03-15"},
			want:   []string{"BDAY;X-APPLE-OMIT-YEAR=1604:19900315"},
		},
	})
}

// RFC 6350 erratum 3845: the comma of a data: URI is escaped like any comma in
// a text value. The upgrade writes it unescaped, as RFC 2397 spells it.
func TestConvertVCardVersionUnpacksDataURIsWithEscapedCommas(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "escaped comma downgrades",
			target: "3.0",
			source: []string{`PHOTO:data:image/png;base64\,iVBORw0K`},
			want:   []string{"PHOTO;ENCODING=b;TYPE=PNG:iVBORw0K"},
		},
		{
			name:   "upgrade writes the comma unescaped",
			target: "4.0",
			source: []string{"PHOTO;ENCODING=b;TYPE=PNG:iVBORw0K"},
			want:   []string{"PHOTO:data:image/png;base64,iVBORw0K"},
		},
	})
}

// RFC 6350 Section 7.2 and erratum 3846: GEO is a geo: URI in 4.0 and a pair of
// numbers in 3.0; the URI may carry altitude, parameters and an escaped comma.
func TestConvertVCardVersionGeographicPositions(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "escaped comma",
			target: "3.0",
			source: []string{`GEO:geo:37.386013\,-122.082932`},
			want:   []string{"GEO:37.386013;-122.082932"},
		},
		{
			name:   "uncertainty parameter is not part of the position",
			target: "3.0",
			source: []string{"GEO:geo:1,2;u=35"},
			want:   []string{"GEO:1;2"},
		},
		{
			name:   "altitude has no place in 3.0",
			target: "3.0",
			source: []string{"GEO:geo:1,2,3"},
			want:   []string{"GEO:1;2"},
		},
		{
			name:   "scheme in any case",
			target: "3.0",
			source: []string{"GEO:GEO:1,2"},
			want:   []string{"GEO:1;2"},
		},
		{
			name:   "a 3.0 card already holding a URI keeps it",
			target: "4.0",
			source: []string{"GEO:geo:1,2"},
			want:   []string{"GEO:geo:1,2"},
		},
	})
}

// RFC 2426 Section 3.4.1 makes utc-offset the default TZ value in 3.0; RFC
// 6350 Section 6.5.1 makes text the default in 4.0.
func TestConvertVCardVersionTimeZoneValueTypes(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "offset upgrades to the basic form with its type",
			target: "4.0",
			source: []string{"TZ:-05:00"},
			want:   []string{"TZ;VALUE=utc-offset:-0500"},
		},
		{
			name:   "text stays text",
			target: "4.0",
			source: []string{"TZ;VALUE=text:America/New_York"},
			want:   []string{"TZ;VALUE=text:America/New_York"},
		},
		{
			name:   "a name written without a type is text in 4.0 already",
			target: "4.0",
			source: []string{"TZ:America/New_York"},
			want:   []string{"TZ:America/New_York"},
		},
		{
			name:   "text is labelled for 3.0",
			target: "3.0",
			source: []string{"TZ:America/New_York"},
			want:   []string{"TZ;VALUE=text:America/New_York"},
		},
		{
			name:   "offset downgrades to the extended form without a type",
			target: "3.0",
			source: []string{"TZ;VALUE=utc-offset:-0500"},
			want:   []string{"TZ:-05:00"},
		},
	})
	assertConversionRoundTrip(t, "3.0", "TZ:-05:00", "TZ;VALUE=text:Europe/Paris")
}

// Names derived during conversion are text, so the characters that structure
// N and lists have to be escaped or split properly.
func TestConvertVCardVersionDerivedNamesAreEscaped(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "a semicolon in FN stays inside one N component",
			target: "3.0",
			source: []string{"FN:A;B"},
			want:   []string{"FN:A;B", `N:A\;B;;;;`},
		},
		{
			name:   "a comma in FN stays inside one N component",
			target: "3.0",
			source: []string{"FN:Doe, John"},
			want:   []string{"FN:Doe, John", `N:John;Doe\,;;;`},
		},
		{
			name:   "an already escaped FN is not escaped twice",
			target: "3.0",
			source: []string{`FN:A\;B`},
			want:   []string{`FN:A\;B`, `N:A\;B;;;;`},
		},
		{
			name:   "a list of given names is spoken as separate names",
			target: "4.0",
			source: []string{"N:Adams;Alice,Ann;;;"},
			want:   []string{"N:Adams;Alice,Ann;;;", "FN:Alice Ann Adams"},
		},
		{
			name:   "an escaped comma stays in the name",
			target: "4.0",
			source: []string{`N:Adams;Al\,ice;;;`},
			want:   []string{`N:Adams;Al\,ice;;;`, `FN:Al\,ice Adams`},
		},
		{
			name:   "an empty N is filled in rather than duplicated",
			target: "3.0",
			source: []string{"FN:Alice Adams", "N:"},
			want:   []string{"FN:Alice Adams", "N:Adams;Alice;;;"},
		},
		{
			name:   "an empty FN is filled in rather than duplicated",
			target: "4.0",
			source: []string{"FN:", "N:Adams;Alice;;;"},
			want:   []string{"FN:Alice Adams", "N:Adams;Alice;;;"},
		},
	})
}

func TestConvertVCardVersionDateEdges(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "fractional seconds are dropped from a basic time",
			target: "4.0",
			source: []string{"BDAY:1985-04-12T10:00:00.000-05:00"},
			want:   []string{"BDAY:19850412T100000-0500"},
		},
		{
			name:   "a date-only revision becomes a timestamp",
			target: "4.0",
			source: []string{"REV:2026-09-13"},
			want:   []string{"REV:20260913T000000Z"},
		},
		{
			name:   "a reduced time expands to the extended form",
			target: "3.0",
			source: []string{"BDAY:19850412T1030", "ANNIVERSARY:T1030", "REV:20260913T10Z"},
			want:   []string{"BDAY:1985-04-12T10:30", "X-ANNIVERSARY:T10:30", "REV:2026-09-13T10Z"},
		},
		{
			name:   "an extended reduced time compacts",
			target: "4.0",
			source: []string{"BDAY:1985-04-12T10:30-05:00"},
			want:   []string{"BDAY:19850412T1030-0500"},
		},
	})
}

// DEATHDATE is mapped like the other dates; the properties RFC 6474, RFC 6715
// and RFC 8605 added are carried like the ones RFC 6350 added.
func TestConvertVCardVersionCarriesIANAProperties(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "downgrade",
			target: "3.0",
			source: []string{
				"FN:Alice Adams", "N:Adams;Alice;;;",
				"EXPERTISE;LEVEL=expert:Go", "HOBBY;LEVEL=high:Chess", "INTEREST;LEVEL=medium:Opera",
				"DEATHDATE:20200315", "BIRTHPLACE:Springfield", "DEATHPLACE:Shelbyville",
				"CONTACT-URI:mailto:contact@example.com", "ORG-DIRECTORY:https://example.com/dir",
			},
			want: []string{
				"FN:Alice Adams", "N:Adams;Alice;;;",
				"X-CALCARD-EXPERTISE;LEVEL=expert:Go", "X-CALCARD-HOBBY;LEVEL=high:Chess", "X-CALCARD-INTEREST;LEVEL=medium:Opera",
				"X-CALCARD-DEATHDATE:2020-03-15", "X-CALCARD-BIRTHPLACE:Springfield", "X-CALCARD-DEATHPLACE:Shelbyville",
				"X-CALCARD-CONTACT-URI:mailto:contact@example.com", "X-CALCARD-ORG-DIRECTORY:https://example.com/dir",
			},
		},
		{
			name:   "a textual death date is not date-mapped",
			target: "3.0",
			source: []string{"FN:Alice Adams", "N:Adams;Alice;;;", "DEATHDATE;VALUE=text:circa 1800"},
			want:   []string{"FN:Alice Adams", "N:Adams;Alice;;;", "X-CALCARD-DEATHDATE;VALUE=text:circa 1800"},
		},
	})
	assertConversionRoundTrip(t, "4.0",
		"FN:Alice Adams", "N:Adams;Alice;;;",
		"EXPERTISE;LEVEL=expert:Go", "DEATHDATE:20200315", "BIRTHPLACE:Springfield", "CONTACT-URI:mailto:contact@example.com",
	)
}

// RFC 6350 Section 6.6.5 binds producers: a MEMBER without KIND:group is
// accepted, since refusing it would lose the contact, and the kinds map onto
// the address book server's names.
func TestConvertVCardVersionKindMapping(t *testing.T) {
	for _, kind := range []string{"individual", "group", "org", "location"} {
		runConversionCases(t, []conversionCase{{
			name:   "KIND:" + kind,
			target: "3.0",
			source: []string{"FN:x", "N:x;;;;", "KIND:" + kind},
			want:   []string{"FN:x", "N:x;;;;", "X-ADDRESSBOOKSERVER-KIND:" + kind},
		}})
	}
	card := buildVCard("4.0", "UID:u", "FN:Team", "MEMBER:urn:uuid:alice")
	if err := vcard.ValidateSubmitted(card, true); err != nil {
		t.Errorf("a MEMBER without KIND:group is refused: %v", err)
	}
}

// RFC 6350 Section 3.4: escapes in lists and structured values survive.
func TestConvertVCardVersionKeepsTextEscapesInLists(t *testing.T) {
	lines := []string{`NICKNAME:a\,b,c`, `CATEGORIES:x,y\,z`, `ADR:;;1 Main\; Apt 2;Town;;;`, `NOTE:line\nbreak\\ done`}
	assertConversionRoundTrip(t, "3.0", append([]string{"FN:x", "N:x;;;;"}, lines...)...)
	assertConversionRoundTrip(t, "4.0", append([]string{"FN:x", "N:x;;;;"}, lines...)...)
}

// The binary variants real clients write: Android and Outlook spell the
// encoding BASE64, others add VALUE=BINARY, and a missing TYPE is unknown.
func TestConvertVCardVersionBinaryVariants(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{name: "BASE64 spelling", target: "4.0", source: []string{"PHOTO;ENCODING=BASE64;TYPE=JPEG:/9j/4AAQ"}, want: []string{"PHOTO:data:image/jpeg;base64,/9j/4AAQ"}},
		{name: "VALUE=BINARY", target: "4.0", source: []string{"PHOTO;VALUE=BINARY;ENCODING=b;TYPE=JPEG:/9j/4AAQ"}, want: []string{"PHOTO:data:image/jpeg;base64,/9j/4AAQ"}},
		{name: "no type", target: "4.0", source: []string{"PHOTO;ENCODING=b:/9j/4AAQ"}, want: []string{"PHOTO:data:application/octet-stream;base64,/9j/4AAQ"}},
		{name: "PGP key", target: "4.0", source: []string{"KEY;ENCODING=b;TYPE=PGP:AAAA"}, want: []string{"KEY:data:application/pgp-keys;base64,AAAA"}},
		{name: "a data URI that is not base64 stays a URI", target: "3.0", source: []string{"PHOTO:data:text/plain,hello"}, want: []string{"PHOTO;VALUE=uri:data:text/plain,hello"}},
	})
}

func TestConvertVCardVersionFoldsLongLines(t *testing.T) {
	photo := strings.Repeat("QUJD", 1024)
	cards := map[string]struct {
		from, target, line string
	}{
		"upgrade":   {"3.0", "4.0", "PHOTO;ENCODING=b;TYPE=JPEG:" + photo},
		"downgrade": {"4.0", "3.0", "NOTE:" + strings.Repeat("long note ", 40)},
	}
	for name, tc := range cards {
		t.Run(name, func(t *testing.T) {
			got, ok := convertVCardVersion(buildVCard(tc.from, "FN:x", "N:x;;;;", tc.line), tc.target)
			if !ok {
				t.Fatal("conversion refused")
			}
			if longest := longestLineOctets(got); longest > 75 {
				t.Errorf("a line of %d octets is not folded at 75", longest)
			}
			if unfolded := strings.ReplaceAll(got, "\r\n ", ""); !strings.Contains(unfolded, strings.SplitN(tc.line, ":", 2)[1][:100]) {
				t.Errorf("folding changed the value:\n%s", got)
			}
		})
	}
}

// RFC 6350 Sections 3.3 and 6.7.9: VERSION follows BEGIN immediately.
func TestConvertVCardVersionPutsVersionRightAfterBegin(t *testing.T) {
	for _, declaration := range []string{"VERSION:3.0", "version:3.0"} {
		raw := "BEGIN:VCARD\r\nUID:a\r\nFN:A\r\nN:A;;;;\r\n" + declaration + "\r\nEND:VCARD\r\n"
		got, ok := convertVCardVersion(raw, "4.0")
		if !ok {
			t.Fatal("conversion refused")
		}
		lines := strings.Split(got, "\r\n")
		if !strings.EqualFold(lines[1], "VERSION:4.0") {
			t.Errorf("%s: VERSION does not follow BEGIN:\n%s", declaration, got)
		}
		if strings.Count(strings.ToUpper(got), "VERSION") != 1 {
			t.Errorf("%s: VERSION repeated:\n%s", declaration, got)
		}
	}
}
