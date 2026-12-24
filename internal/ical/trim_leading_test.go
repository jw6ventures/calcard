package ical

import "testing"

func TestTrimLeading(t *testing.T) {
	const object = "BEGIN:VCALENDAR\r\n\r\nEND:VCALENDAR\r\n\r\n"
	for _, prefix := range []string{"", "\r\n", "\n", "\r", " \r\n", "\t", ByteOrderMark, ByteOrderMark + "\r\n", "\r\n\r\n"} {
		if got := TrimLeading(prefix + object); got != object {
			t.Errorf("TrimLeading after %q = %q, want %q", prefix, got, object)
		}
	}
	if got := TrimLeading("\r\n \r\n"); got != "" {
		t.Errorf("TrimLeading of white space alone = %q, want nothing", got)
	}
}
