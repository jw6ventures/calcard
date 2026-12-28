package dav

import (
	"context"
	"math"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/config"
)

func TestValidLanguageTag(t *testing.T) {
	longest := strings.Repeat("abcdefg-", 7) + "abcdefgh"
	for lang, want := range map[string]bool{
		"":              true,
		"de":            true,
		"zh-Hant-TW":    true,
		"x-klingon":     true,
		"de-1996":       true,
		longest:         true,
		longest + "-a":  false,
		"abcdefghi":     false,
		"de_DE":         false,
		"en--GB":        false,
		"-en":           false,
		"en-":           false,
		"en GB":         false,
		"dé":            false,
		"en\"><script>": false,
	} {
		if got := validLanguageTag(lang); got != want {
			t.Errorf("validLanguageTag(%q) = %v, want %v", lang, got, want)
		}
	}
	if len(longest) != maxLanguageTagOctets {
		t.Errorf("longest tag tested has %d octets, want %d", len(longest), maxLanguageTagOctets)
	}
}

func TestPropertyUpdateExceedsLimit(t *testing.T) {
	const namespaces = `xmlns:D="DAV:" xmlns:X="urn:x"`
	update := func(content string) string {
		return `<D:propertyupdate ` + namespaces + `>` + content + `</D:propertyupdate>`
	}
	for _, tc := range []struct {
		name  string
		limit int
		body  string
		want  bool
	}{
		{"at the limit", 2, update(`<D:set><D:prop><X:a/><X:b/></D:prop></D:set>`), false},
		{"past the limit", 2, update(`<D:set><D:prop><X:a/><X:b/><X:c/></D:prop></D:set>`), true},
		{"repeats count", 2, update(`<D:set><D:prop><X:a/><X:a/><X:a/></D:prop></D:set>`), true},
		{"counted across instructions", 2, update(`<D:set><D:prop><X:a/></D:prop></D:set><D:remove><D:prop><X:a/></D:prop></D:remove><D:set><D:prop><X:a/></D:prop></D:set>`), true},
		{"what a value holds is not counted", 2, update(`<D:set><D:prop><X:a><D:set/><D:prop><X:b/><X:c/><X:d/></D:prop></X:a></D:prop></D:set>`), false},
		{"other elements are not counted", 2, update(`<X:set><D:prop><X:a/><X:b/><X:c/></D:prop></X:set><D:set><X:prop><X:a/><X:b/><X:c/></X:prop></D:set>`), false},
		{"counted before the body turns malformed", 2, update(`<D:set><D:prop><X:a/><X:b/><X:c/></D:set>`), true},
		{"limit off", math.MaxInt, update(`<D:set><D:prop>` + strings.Repeat(`<X:a/>`, 5000) + `</D:prop></D:set>`), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			cfg.DAV.MaxRequestedProperties = tc.limit
			h := NewDavServer(Options{Config: cfg})
			if got := h.propertyUpdateExceedsLimit(context.Background(), []byte(tc.body)); got != tc.want {
				t.Errorf("propertyUpdateExceedsLimit() = %v, want %v", got, tc.want)
			}
		})
	}
}
