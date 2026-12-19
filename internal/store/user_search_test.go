package store

import (
	"strings"
	"testing"
	"unicode"
	"unicode/utf8"
)

// toLowerIntoASCII is every non-ASCII character strings.ToLower maps to ASCII
// text, and that text: loweredUserText maps them after lower().
var toLowerIntoASCII = map[rune]string{
	'\u0130': "i", // LATIN CAPITAL LETTER I WITH DOT ABOVE
	'\u212A': "k", // KELVIN SIGN
}

// TestToLowerMapsIntoASCIIOnlyFromASCIIAndTwoCharacters checks, over every
// character, what the proof of loweredUserText rests on: strings.ToLower maps
// an ASCII character to its lowercase form, the characters of
// toLowerIntoASCII to their ASCII letters, and every other character to
// non-empty text holding no ASCII byte.
func TestToLowerMapsIntoASCIIOnlyFromASCIIAndTwoCharacters(t *testing.T) {
	for r := rune(0); r <= unicode.MaxRune; r++ {
		if !utf8.ValidRune(r) {
			continue
		}
		lowered := strings.ToLower(string(r))
		switch want, intoASCII := toLowerIntoASCII[r]; {
		case r < utf8.RuneSelf:
			want := r
			if 'A' <= r && r <= 'Z' {
				want = r + ('a' - 'A')
			}
			if lowered != string(want) {
				t.Errorf("ToLower(%q) = %q, want %q", r, lowered, want)
			}
		case intoASCII:
			if lowered != want {
				t.Errorf("ToLower(%U) = %q, want %q", r, lowered, want)
			}
		case lowered == "" || strings.IndexFunc(lowered, func(c rune) bool { return c < utf8.RuneSelf }) >= 0:
			t.Errorf("ToLower(%U) = %q holds ASCII text; add it to toLowerIntoASCII and loweredUserText", r, lowered)
		}
	}
}

func TestListActiveContainingRefusesTermsItCannotMatchAsLowered(t *testing.T) {
	for _, term := range []string{"Ali", "\u00e9", "a\x00b", "\u0130"} {
		for _, search := range []ActiveUserSearch{{DisplayName: []string{term}}, {Email: []string{term}}, {MailtoEmail: []string{term}}} {
			if err := search.validate(); err == nil {
				t.Errorf("validate(%+v) = nil, want an error", search)
			}
		}
	}
	if err := (ActiveUserSearch{DisplayName: []string{"a%b_c\\d e"}, Email: []string{"@"}, MailtoEmail: []string{"mailto:"}}).validate(); err != nil {
		t.Errorf("validate(lowercase ASCII) = %v, want nil", err)
	}
}
