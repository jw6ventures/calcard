package dav

import "testing"

// Parameters RFC 6350 added ride across a 3.0 card under an X-CALCARD- name, so
// the PUT a 3.0 client sends after editing one field does not delete them.
func TestConvertVCardVersionCarriesParametersVCard3CannotExpress(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "downgrade renames the 4.0-only parameters in place",
			target: "3.0",
			source: []string{"EMAIL;ALTID=1;PID=1.1;TYPE=WORK:alice@example.com", "N;SORT-AS=Adams:Adams;Alice;;;"},
			want:   []string{"EMAIL;X-CALCARD-ALTID=1;X-CALCARD-PID=1.1;TYPE=WORK:alice@example.com", "N;X-CALCARD-SORT-AS=Adams:Adams;Alice;;;"},
		},
		{
			name:   "a media type on a photo reference is carried",
			target: "3.0",
			source: []string{"PHOTO;MEDIATYPE=image/jpeg:https://example.com/a.jpg"},
			want:   []string{"PHOTO;X-CALCARD-MEDIATYPE=image/jpeg;VALUE=uri:https://example.com/a.jpg"},
		},
		{
			name:   "upgrade restores the carried parameters",
			target: "4.0",
			source: []string{"FN:Alice Adams", "EMAIL;X-CALCARD-ALTID=1;X-CALCARD-PID=1.1;TYPE=WORK:alice@example.com", "N;X-CALCARD-SORT-AS=Adams:Adams;Alice;;;"},
			want:   []string{"FN:Alice Adams", "EMAIL;ALTID=1;PID=1.1;TYPE=WORK:alice@example.com", "N;SORT-AS=Adams:Adams;Alice;;;"},
		},
	})
}

func TestConvertVCardVersionRoundTripKeepsVCard4OnlyParameters(t *testing.T) {
	assertConversionRoundTrip(t, "4.0",
		"FN:Alice Adams",
		"N;SORT-AS=Adams:Adams;Alice;;;",
		"EMAIL;ALTID=1;PID=1.1;TYPE=work:alice@example.com",
		"TEL;PID=2.1,3.1;TYPE=cell:+15555550123",
		"PHOTO;MEDIATYPE=image/jpeg:https://example.com/a.jpg",
	)
}

// RFC 6350 Section 5.3: PREF is a rank, 1 to 100, and a 3.0 card has only the
// TYPE=PREF flag. The rank rides along so the upgrade can restore it.
func TestConvertVCardVersionKeepsPreferenceRanks(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "downgrade flags every ranked value and carries ranks other than 1",
			target: "3.0",
			source: []string{"EMAIL;PREF=1:a@example.com", "EMAIL;PREF=2:b@example.com"},
			want:   []string{"EMAIL;TYPE=PREF:a@example.com", "EMAIL;TYPE=PREF;X-CALCARD-PREF=2:b@example.com"},
		},
		{
			name:   "upgrade restores a carried rank",
			target: "4.0",
			source: []string{"EMAIL;TYPE=PREF:a@example.com", "EMAIL;TYPE=PREF;X-CALCARD-PREF=2:b@example.com"},
			want:   []string{"EMAIL;PREF=1:a@example.com", "EMAIL;PREF=2:b@example.com"},
		},
		{
			name:   "a client that clears the flag drops the stale rank",
			target: "4.0",
			source: []string{"EMAIL;TYPE=HOME;X-CALCARD-PREF=2:b@example.com"},
			want:   []string{"EMAIL;TYPE=HOME:b@example.com"},
		},
	})
	assertConversionRoundTrip(t, "4.0", "EMAIL;PREF=1:a@example.com", "EMAIL;PREF=2:b@example.com", "TEL;TYPE=home;PREF=100:+15555550123")
}

// RFC 6350 Section 5.3 limits PREF to 1 through 100. The server does not
// enforce it on the way in; whatever a client wrote comes back unchanged.
func TestConvertVCardVersionKeepsOutOfRangePreferenceVerbatim(t *testing.T) {
	for _, pref := range []string{"0", "101", "abc"} {
		t.Run(pref, func(t *testing.T) {
			assertConversionRoundTrip(t, "4.0", "EMAIL;PREF="+pref+":a@example.com")
			down, _ := convertVCardVersion(buildVCard("4.0", "EMAIL;PREF="+pref+":a@example.com"), "3.0")
			if want := buildVCard("3.0", "EMAIL;TYPE=PREF;X-CALCARD-PREF="+pref+":a@example.com"); down != want {
				t.Errorf("downgrade = %q, want %q", down, want)
			}
		})
	}
}

// RFC 6350 Section 5.4: values sharing an ALTID are one value in several
// forms, and RFC 2426 allows one N and one FN. The first stays; the others ride
// along.
func TestConvertVCardVersionDowngradesAlternativesToOneName(t *testing.T) {
	source := []string{
		"FN;ALTID=1;LANGUAGE=ja:Yamada Taro",
		"FN;ALTID=1;LANGUAGE=en:Taro Yamada",
		"N;ALTID=2;LANGUAGE=ja:Yamada;Taro;;;",
		"N;ALTID=2;LANGUAGE=en:Yamada;Taro;;;",
		"N;ALTID=3:Other;Name;;;",
	}
	runConversionCases(t, []conversionCase{{
		name:   "later alternatives are carried under X-CALCARD-",
		target: "3.0",
		source: source,
		want: []string{
			"FN;X-CALCARD-ALTID=1;LANGUAGE=ja:Yamada Taro",
			"X-CALCARD-FN;ALTID=1;LANGUAGE=en:Taro Yamada",
			"N;X-CALCARD-ALTID=2;LANGUAGE=ja:Yamada;Taro;;;",
			"X-CALCARD-N;ALTID=2;LANGUAGE=en:Yamada;Taro;;;",
			"X-CALCARD-N;ALTID=3:Other;Name;;;",
		},
	}})
	assertConversionRoundTrip(t, "4.0", source...)
}

// RFC 6350 Section 6.4.1 and erratum 3488: a TYPE value list may be quoted.
func TestConvertVCardVersionReadsQuotedTypeLists(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "a quoted list holding PREF upgrades to the rank",
			target: "4.0",
			source: []string{`EMAIL;TYPE="INTERNET,PREF":a@example.com`},
			want:   []string{"EMAIL;PREF=1:a@example.com"},
		},
		{
			name:   "a quoted list is not quoted again when the rank is added",
			target: "3.0",
			source: []string{`TEL;TYPE="voice,work";PREF=1:+15555550123`},
			want:   []string{"TEL;TYPE=voice,work,PREF:+15555550123"},
		},
		{
			name:   "other parameters keep the quotes their delimiters need",
			target: "4.0",
			source: []string{`TEL;TYPE="voice,work";X-NOTE="a,b;c":+15555550123`},
			want:   []string{`TEL;TYPE=voice,work;X-NOTE="a,b;c":+15555550123`},
		},
	})
}

// Apple writes lower-case, repeated TYPE parameters; they are one list.
func TestConvertVCardVersionReadsRepeatedLowerCaseTypeParameters(t *testing.T) {
	runConversionCases(t, []conversionCase{{
		name:   "apple telephone and email",
		target: "4.0",
		source: []string{"item1.TEL;type=CELL;type=VOICE;type=pref:+15555550123", "EMAIL;type=INTERNET;type=HOME;type=pref:a@example.com"},
		want:   []string{"item1.TEL;TYPE=CELL,VOICE;PREF=1:+15555550123", "EMAIL;TYPE=HOME;PREF=1:a@example.com"},
	}})
}

// RFC 6868 caret sequences are decoded by readers that know them, never by the
// server; one it does not know is left in place (RFC 6868 Section 3).
func TestConvertVCardVersionLeavesCaretEncodingAlone(t *testing.T) {
	line := `X-A;X-ADDRESS=Pittsburgh^n115 Federal St;X-P=a^'b^^c;X-U=^x:v`
	assertConversionRoundTrip(t, "3.0", line)
	assertConversionRoundTrip(t, "4.0", line)
	runConversionCases(t, []conversionCase{{
		name:   "a quoted value keeps its caret sequences",
		target: "4.0",
		source: []string{`X-A;X-ADDRESS="Pittsburgh^n115, Federal St":v`},
		want:   []string{`X-A;X-ADDRESS="Pittsburgh^n115, Federal St":v`},
	}})
}

func TestConvertVCardVersionDowngradeKeepsOneFormattedName(t *testing.T) {
	runConversionCases(t, []conversionCase{
		{
			name:   "plain name then alternatives",
			target: "3.0",
			source: []string{"FN:Plain", "FN;ALTID=1;LANGUAGE=ja:J", "N:Plain;;;;"},
			want:   []string{"FN:Plain", "X-CALCARD-FN;ALTID=1;LANGUAGE=ja:J", "N:Plain;;;;"},
		},
		{
			name:   "two plain names",
			target: "3.0",
			source: []string{"FN:A", "FN:B", "N:A;;;;"},
			want:   []string{"FN:A", "X-CALCARD-FN:B", "N:A;;;;"},
		},
	})
	assertConversionRoundTrip(t, "4.0", "FN:A", "FN:B", "FN;ALTID=1;LANGUAGE=ja:J", "N:A;;;;")
}

// A second N is valid in 4.0 only as an alternative (RFC 6350 Section 6.2.2),
// so a carried N with no ALTID, such as one a 3.0 client invented, stays carried.
func TestConvertVCardVersionDoesNotRestoreASecondN(t *testing.T) {
	runConversionCases(t, []conversionCase{{
		name:   "carried N without an alternative marker",
		target: "4.0",
		source: []string{"FN:x", "N;X-CALCARD-ALTID=1;LANGUAGE=ja:J;;;;", "X-CALCARD-N:E;;;;"},
		want:   []string{"FN:x", "N;ALTID=1;LANGUAGE=ja:J;;;;", "X-CALCARD-N:E;;;;"},
	}})
}

// Apple's year-less birthday is a stand-in year with a parameter naming it, and
// has to come back from 4.0 that way: RFC 2426 has no truncated date.
func TestConvertVCardVersionAppleYearlessBirthdayRoundTrips(t *testing.T) {
	assertConversionRoundTrip(t, "3.0", "FN:x", "N:x;;;;", "BDAY;X-APPLE-OMIT-YEAR=1604:1604-03-15")
	runConversionCases(t, []conversionCase{{
		name:   "a 4.0 year-less birthday gets the stand-in year",
		target: "3.0",
		source: []string{"FN:x", "N:x;;;;", "BDAY:--0315"},
		want:   []string{"FN:x", "N:x;;;;", "BDAY;X-APPLE-OMIT-YEAR=1604:1604-03-15"},
	}})
}
