package vcard

import (
	"errors"
	"strings"
	"testing"
)

func cardWithLines(version string, lines ...string) string {
	return "BEGIN:VCARD\r\nVERSION:" + version + "\r\n" + strings.Join(lines, "\r\n") + "\r\nEND:VCARD\r\n"
}

// A line that is not a content line cannot be stored and served back as the
// card the client wrote: it is either a mangled property or a stray fragment.
func TestValidateRefusesLinesThatAreNotContentLines(t *testing.T) {
	tests := []struct {
		name string
		line string
	}{
		{name: "bare text", line: "garbage"},
		{name: "space in a property name", line: "X-BAD NAME:v"},
		{name: "quoted-printable continuation without a colon", line: "=E2=80=A6"},
		{name: "empty property name", line: ":v"},
		{name: "empty group name", line: ".TEL:+15555550123"},
		{name: "space in a group name", line: "my group.TEL:+15555550123"},
		{name: "unterminated quoted parameter", line: `TEL;TYPE="work:+15555550123`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			card := cardWithLines("3.0", "UID:u", "FN:x", tt.line)
			err := ValidateSubmitted(card, true)
			if !errors.Is(err, ErrMalformed) {
				t.Fatalf("ValidateSubmitted() error = %v, want ErrMalformed", err)
			}
			if _, err := InspectSubmitted(card, true); !errors.Is(err, ErrMalformed) {
				t.Fatalf("InspectSubmitted() error = %v, want ErrMalformed", err)
			}
			if err := Validate(card, true); err != nil {
				t.Fatalf("Validate() of a stored card refused %q: %v", tt.line, err)
			}
		})
	}
}

func TestValidateAcceptsEveryShapeOfContentLine(t *testing.T) {
	lines := []string{
		"item1.TEL;type=CELL;type=pref:+15555550123",
		"item1.X-ABLabel:Direct",
		"X-CUSTOM-1:kept",
		"X-CUSTOM_FIELD:kept",
		"item_1.EMAIL:a@example.com",
		`ADR;GEO="geo:12.3457,78.910":;;1 Main;;;;`,
		"NOTE:",
		"EMAIL;TYPE=INTERNET,PREF:a@example.com",
		"TEL;WORK;VOICE:+15555550123",
	}
	for _, line := range lines {
		if err := ValidateSubmitted(cardWithLines("3.0", "UID:u", "FN:x", line), true); err != nil {
			t.Errorf("ValidateSubmitted() refused %q: %v", line, err)
		}
	}
}

// RFC 6350 Section 6.2.1 requires the FN property; an empty text value is
// grammatical, and a phone-only contact has no name to put in it.
func TestValidateAcceptsAnEmptyFormattedName(t *testing.T) {
	for _, fn := range []string{"FN:", "FN: ", "FN;LANGUAGE=en:"} {
		t.Run(fn, func(t *testing.T) {
			card := cardWithLines("3.0", "UID:u", fn, "TEL:+15555550123")
			if err := Validate(card, true); err != nil {
				t.Fatalf("Validate() refused an empty FN: %v", err)
			}
			s := ReadStructure(card)
			if !s.HasFN {
				t.Error("HasFN = false for a card that carries an FN property")
			}
		})
	}
	if err := Validate(cardWithLines("3.0", "UID:u", "TEL:+15555550123"), true); !errors.Is(err, ErrMissingFN) {
		t.Fatalf("Validate() without any FN error = %v, want ErrMissingFN", err)
	}
}

// The refusal names the line, for whoever has to fix the card, but it is
// logged, so it quotes only what reads as a property name.
func TestValidateSubmittedDescribesTheRefusedLine(t *testing.T) {
	const prefix = "VCARD contains a line that is not a content line: "
	tests := []struct {
		name string
		line string
		want string
	}{
		{name: "slash in a name", line: "X-messaging/aim-All:joe", want: `unfolded line 5, property name "X-messaging/aim-All"`},
		{name: "parameters left out", line: "X-a/b;TYPE=secret:joe", want: `unfolded line 5, property name "X-a/b"`},
		{name: "space before the colon", line: "X-LEGACY :joe", want: `unfolded line 5, property name "X-LEGACY "`},
		{name: "control character", line: "X-a\x1bb:joe", want: "unfolded line 5"},
		{name: "email address fragment", line: "joe@example.com:x", want: "unfolded line 5"},
		{name: "phone number fragment", line: "+15551234567:x", want: "unfolded line 5"},
		{name: "digits fragment", line: "555/1234:x", want: "unfolded line 5"},
		{name: "list fragment", line: "a,b:x", want: "unfolded line 5"},
		{name: "no colon", line: "secret", want: "unfolded line 5"},
		{name: "empty name", line: ":secret", want: "unfolded line 5"},
		{name: "prose fragment", line: "call the secret number at 5:30", want: "unfolded line 5"},
		{name: "quoted-printable fragment", line: "=73ecret:x", want: "unfolded line 5"},
		{name: "overlong name", line: strings.Repeat("s/", 40) + ":x", want: "unfolded line 5"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateSubmitted(cardWithLines("3.0", "UID:u", "FN:x", tt.line, "also not a content line"), true)
			if err == nil || err.Error() != prefix+tt.want {
				t.Fatalf("ValidateSubmitted() error = %v, want %q", err, prefix+tt.want)
			}
		})
	}
}

func TestValidateReplacementAcceptsOnlyTheStoredNonContentLines(t *testing.T) {
	stored := []StoredLine{
		{Text: "UID:u", Served: "UID:u"},
		{Text: "X-a/b:joe", Served: "X-a/b:joe"},
		{Text: "line two", Served: "line two"},
		{Text: "X-c/d;HOME:joe", Served: "X-c/d;TYPE=HOME:joe"},
	}
	for _, form := range []string{"X-c/d;HOME:joe", "X-c/d;TYPE=HOME:joe"} {
		if err := ValidateReplacement(cardWithLines("4.0", "UID:u", "FN:x", form), stored, true); err != nil {
			t.Errorf("ValidateReplacement() refused %q: %v", form, err)
		}
	}
	if err := ValidateReplacement(cardWithLines("3.0", "UID:u", "FN:y", "line two", "X-a/b:joe "), stored, true); err != nil {
		t.Errorf("ValidateReplacement() refused the stored card's own lines: %v", err)
	}
	for name, lines := range map[string][]string{
		"changed value": {"UID:u", "FN:x", "X-a/b:ann"},
		"changed case":  {"UID:u", "FN:x", "X-A/b:joe"},
		"repeated line": {"UID:u", "FN:x", "X-a/b:joe", "X-a/b:joe"},
		"both forms":    {"UID:u", "FN:x", "X-c/d;HOME:joe", "X-c/d;TYPE=HOME:joe"},
		"both reversed": {"UID:u", "FN:x", "X-c/d;TYPE=HOME:joe", "X-c/d;HOME:joe"},
	} {
		err := ValidateReplacement(cardWithLines("3.0", lines...), stored, true)
		if !errors.Is(err, ErrNonContentLine) || !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: ValidateReplacement() error = %v, want ErrNonContentLine", name, err)
		}
	}
	if err := ValidateReplacement(cardWithLines("3.0", "UID:u", "X-a/b:joe"), stored, true); !errors.Is(err, ErrMissingFN) {
		t.Errorf("ValidateReplacement() without FN = %v, want ErrMissingFN", err)
	}
}
