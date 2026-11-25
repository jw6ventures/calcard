package vcard

import "testing"

// RFC 6350 Section 5.3: PREF is a rank from 1 (most preferred) to 100; vCard
// 3.0 marks the preferred value with TYPE=PREF.
func TestPreferenceRank(t *testing.T) {
	tests := []struct {
		raw      string
		wantRank int
		wantOK   bool
	}{
		{raw: "EMAIL:a@example.com"},
		{raw: "EMAIL;PREF=1:a@example.com", wantRank: 1, wantOK: true},
		{raw: "EMAIL;PREF=2:a@example.com", wantRank: 2, wantOK: true},
		{raw: `EMAIL;PREF="3":a@example.com`, wantRank: 3, wantOK: true},
		{raw: "EMAIL;PREF=100:a@example.com", wantRank: 100, wantOK: true},
		{raw: "EMAIL;TYPE=INTERNET,PREF:a@example.com", wantRank: 1, wantOK: true},
		{raw: "EMAIL;type=pref:a@example.com", wantRank: 1, wantOK: true},
		{raw: "EMAIL;PREF=0:a@example.com"},
		{raw: "EMAIL;PREF=101:a@example.com"},
		{raw: "EMAIL;PREF=abc:a@example.com"},
		{raw: "EMAIL;TYPE=HOME:a@example.com"},
	}
	for _, tt := range tests {
		line, ok := ParseLine(tt.raw)
		if !ok {
			t.Fatalf("ParseLine(%q) failed", tt.raw)
		}
		rank, preferred := line.PreferenceRank()
		if rank != tt.wantRank || preferred != tt.wantOK {
			t.Errorf("%s: PreferenceRank() = %d, %v; want %d, %v", tt.raw, rank, preferred, tt.wantRank, tt.wantOK)
		}
	}
}
