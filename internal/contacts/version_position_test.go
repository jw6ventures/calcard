package contacts

import (
	"context"
	"strings"
	"testing"
	"time"
)

// secondLine returns the content line after BEGIN:VCARD, which RFC 6350
// Sections 3.3 and 6.7.9 reserve for VERSION.
func secondLine(card string) string {
	lines := strings.Split(card, "\r\n")
	if len(lines) < 2 {
		return ""
	}
	return lines[1]
}

func TestRawVCardWithoutUIDKeepsVersionRightAfterBegin(t *testing.T) {
	for _, version := range []string{"3.0", "4.0"} {
		t.Run(version, func(t *testing.T) {
			svc, _ := newTestService()
			body := "BEGIN:VCARD\r\nVERSION:" + version + "\r\nFN:NoUID\r\nEND:VCARD\r\n"
			c, _, err := svc.CreateContact(context.Background(), owner, 1, UpsertInput{RawVCard: body})
			if err != nil {
				t.Fatalf("CreateContact(): %v", err)
			}
			if got := secondLine(c.RawVCard); got != "VERSION:"+version {
				t.Fatalf("line after BEGIN = %q, want VERSION:%s:\n%s", got, version, c.RawVCard)
			}
			if !strings.Contains(c.RawVCard, "UID:"+c.UID+"\r\n") {
				t.Fatalf("the generated UID is missing:\n%s", c.RawVCard)
			}
		})
	}
}

func TestInjectVCardUIDFollowsTheVersionLine(t *testing.T) {
	tests := []struct {
		name string
		body string
		want string
	}{
		{name: "grouped parameterised version", body: "BEGIN:VCARD\r\nitem1.VERSION;X-A=1:3.0\r\nFN:x\r\nEND:VCARD\r\n", want: "BEGIN:VCARD\r\nitem1.VERSION;X-A=1:3.0\r\nUID:u1\r\nFN:x\r\nEND:VCARD\r\n"},
		{name: "folded version", body: "BEGIN:VCARD\r\nVERSION:3.\r\n 0\r\nFN:x\r\nEND:VCARD\r\n", want: "BEGIN:VCARD\r\nVERSION:3.\r\n 0\r\nUID:u1\r\nFN:x\r\nEND:VCARD\r\n"},
		{name: "version not second", body: "BEGIN:VCARD\r\nFN:x\r\nVERSION:3.0\r\nEND:VCARD\r\n", want: "BEGIN:VCARD\r\nUID:u1\r\nFN:x\r\nVERSION:3.0\r\nEND:VCARD\r\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := injectVCardUID(tt.body, "u1"); got != tt.want {
				t.Errorf("injectVCardUID() =\n%q\nwant\n%q", got, tt.want)
			}
		})
	}
}

func TestStructuredEditOfACardWithoutUIDKeepsVersionRightAfterBegin(t *testing.T) {
	stored := "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:Old\r\nN:Old;;;;\r\nEND:VCARD\r\n"
	got, err := mergeStructuredContact(stored, "u1", contactForm{displayName: "New", lastName: "New"}, time.Unix(0, 0))
	if err != nil {
		t.Fatalf("mergeStructuredContact(): %v", err)
	}
	if line := secondLine(got); line != "VERSION:3.0" {
		t.Fatalf("line after BEGIN = %q, want VERSION:3.0:\n%s", line, got)
	}
	if !strings.Contains(got, "UID:u1\r\n") {
		t.Fatalf("the UID is missing:\n%s", got)
	}
}

func TestStructuredEditOfACardWithoutVersionOrUIDPutsVersionFirst(t *testing.T) {
	stored := "BEGIN:VCARD\r\nFN:Old\r\nN:Old;;;;\r\nEND:VCARD\r\n"
	got, err := mergeStructuredContact(stored, "u1", contactForm{displayName: "New", lastName: "New"}, time.Unix(0, 0))
	if err != nil {
		t.Fatalf("mergeStructuredContact(): %v", err)
	}
	if line := secondLine(got); line != "VERSION:3.0" {
		t.Fatalf("line after BEGIN = %q, want VERSION:3.0:\n%s", line, got)
	}
}
