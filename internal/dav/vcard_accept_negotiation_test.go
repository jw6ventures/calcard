package dav

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// RFC 9110 §8.8.3 and §12.5.5 on a GET or HEAD of an address object whose
// vCard version is negotiated: a converted card is its own representation with
// its own strong ETag, so the stored card's tag in If-None-Match does not turn
// a request for the other version into a 304 for the version the client
// cached, and every answer says it varies on Accept. The stored card keeps the
// stored ETag.
func TestRFC9110_NegotiatedVCardHasItsOwnValidator(t *testing.T) {
	target := conditionalDomains[1].member("event")
	upgraded := newConditionalFixture().serve(http.MethodGet, target, "", map[string]string{"Accept": `text/vcard; version="4.0"`})
	if upgraded.Code != http.StatusOK || !strings.Contains(upgraded.Body.String(), "VERSION:4.0") {
		t.Fatalf("GET for 4.0 = %d, want 200 with the converted card: %s", upgraded.Code, upgraded.Body.String())
	}
	convertedTag := upgraded.Header().Get("ETag")
	assertStrongETag(t, convertedTag, "a converted card is tagged with a strong ETag")
	if convertedTag == `"`+conditionalETag+`"` {
		t.Fatalf("converted card carries the stored card's ETag %s", convertedTag)
	}

	for _, tc := range []struct {
		name     string
		header   map[string]string
		want     int
		wantETag string
		wantBody string
	}{
		{name: "stored tag, other version", header: map[string]string{"Accept": `text/vcard; version="4.0"`, "If-None-Match": `"e1"`}, want: http.StatusOK, wantETag: convertedTag, wantBody: "VERSION:4.0"},
		{name: "stored tag, stored version", header: map[string]string{"Accept": `text/vcard; version="3.0"`, "If-None-Match": `"e1"`}, want: http.StatusNotModified, wantETag: `"e1"`},
		{name: "stored tag, no Accept", header: map[string]string{"If-None-Match": `"e1"`}, want: http.StatusNotModified, wantETag: `"e1"`},
		{name: "converted tag, other version", header: map[string]string{"Accept": `text/vcard; version="4.0"`, "If-None-Match": convertedTag}, want: http.StatusNotModified, wantETag: convertedTag},
		{name: "converted tag, stored version", header: map[string]string{"Accept": `text/vcard; version="3.0"`, "If-None-Match": convertedTag}, want: http.StatusOK, wantETag: `"e1"`, wantBody: "VERSION:3.0"},
		{name: "stored tag in If-Match, other version", header: map[string]string{"Accept": `text/vcard; version="4.0"`, "If-Match": `"e1"`}, want: http.StatusPreconditionFailed},
		{name: "converted tag in If-Match, other version", header: map[string]string{"Accept": `text/vcard; version="4.0"`, "If-Match": convertedTag}, want: http.StatusOK, wantETag: convertedTag, wantBody: "VERSION:4.0"},
		{name: "no condition, stored version", header: map[string]string{}, want: http.StatusOK, wantETag: `"e1"`, wantBody: "VERSION:3.0"},
	} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			t.Run(method+"/"+tc.name, func(t *testing.T) {
				rr := newConditionalFixture().serve(method, target, "", tc.header)
				if rr.Code != tc.want {
					t.Fatalf("%s = %d, want %d: %s", method, rr.Code, tc.want, rr.Body.String())
				}
				if tc.wantETag != "" && rr.Header().Get("ETag") != tc.wantETag {
					t.Errorf("ETag %q, want %q", rr.Header().Get("ETag"), tc.wantETag)
				}
				if !strings.Contains(rr.Header().Get("Vary"), "Accept") {
					t.Errorf("Vary %q, want it to name Accept", rr.Header().Get("Vary"))
				}
				if method == http.MethodGet && tc.wantBody != "" && !strings.Contains(rr.Body.String(), tc.wantBody) {
					t.Errorf("body %q, want it to hold %q", rr.Body.String(), tc.wantBody)
				}
			})
		}
	}
}

// largeVCard is a card of several MiB, so reading it once per Accept range
// would take minutes for the tens of thousands of ranges a large header holds.
func largeVCard(version string, extra ...string) string {
	lines := append([]string{"UID:large", "FN:Large", "N:Large;;;;"}, extra...)
	note := "NOTE:" + strings.Repeat("x", 120)
	for range 25_000 {
		lines = append(lines, note)
	}
	return buildVCard(version, lines...)
}

// acceptOfRanges is an Accept header of count text/vcard ranges, each naming
// the version versionOf gives its index.
func acceptOfRanges(count int, versionOf func(int) string) string {
	ranges := make([]string, count)
	for i := range ranges {
		ranges[i] = `text/vcard; version="` + versionOf(i) + `"`
	}
	return strings.Join(ranges, ", ")
}

// An Accept header is the client's, and a card can be megabytes: negotiating
// over tens of thousands of ranges reads the card a bounded number of times,
// whatever versions they name, rather than once per range.
func TestConcurrent_VCardDataForAcceptIsBoundedInTheRangesOfTheHeader(t *testing.T) {
	const ranges = 40_000
	unsupported := func(i int) string { return []string{"2.1", "5.0", "4.1", "3"}[i%4] }
	for _, tc := range []struct {
		name          string
		card          string
		accept        string
		wantConverted bool
	}{
		{name: "unsupported versions", card: largeVCard("3.0"), accept: acceptOfRanges(ranges, unsupported)},
		{name: "a version a 2.1 card has no conversion to", card: largeVCard("2.1"), accept: acceptOfRanges(ranges, func(int) string { return "4.0" })},
		{name: "a card whose VERSION is ambiguous", card: largeVCard("3.0", "VERSION:4.0"), accept: acceptOfRanges(ranges, func(int) string { return "4.0" })},
		{name: "the convertible version repeated among unsupported ones", card: largeVCard("3.0"), accept: acceptOfRanges(ranges, func(i int) string {
			if i%2 == 0 {
				return "4.0"
			}
			return unsupported(i)
		}), wantConverted: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			type result struct {
				data      string
				converted bool
				err       error
			}
			done := make(chan result, 1)
			start := time.Now()
			go func() {
				data, converted, err := vcardDataForAccept(context.Background(), tc.card, tc.accept)
				done <- result{data, converted, err}
			}()
			select {
			case got := <-done:
				if tc.wantConverted {
					if got.err != nil || !got.converted || !strings.Contains(got.data, "VERSION:4.0") {
						t.Fatalf("vcardDataForAccept() converted %v, err %v; want the 4.0 card", got.converted, got.err)
					}
				} else if !errors.Is(got.err, errVCardConversionRefused) {
					t.Fatalf("vcardDataForAccept() err %v, want errVCardConversionRefused", got.err)
				}
				t.Logf("negotiated %d ranges over a %d-byte card in %s", ranges, len(tc.card), time.Since(start))
			case <-time.After(conversionTimeBudget):
				t.Fatalf("negotiating %d ranges over a %d-byte card took longer than %s", ranges, len(tc.card), conversionTimeBudget)
			}
		})
	}
}

// A GET whose client has gone stops converting: the conversion runs under the
// request's context, and a cancelled one ends it with the context's error.
func TestVCardDataForAcceptStopsWithItsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := vcardDataForAccept(ctx, largeVCard("3.0"), `text/vcard; version="4.0"`); !errors.Is(err, context.Canceled) {
		t.Fatalf("vcardDataForAccept() err %v, want context.Canceled", err)
	}
}

// The stored card is served whenever the client accepts its version, a vCard
// without naming one, or the other version only where the card will not
// convert, and the first convertible version named is served otherwise.
func TestVCardDataForAcceptPrefersTheStoredCard(t *testing.T) {
	stored := buildVCard("3.0", "UID:u", "FN:x", "N:x;;;;")
	for _, tc := range []struct {
		accept        string
		wantConverted bool
		wantErr       error
	}{
		{accept: ""},
		{accept: "text/vcard"},
		{accept: `text/vcard; version="4.0", text/vcard; version="3.0"`},
		{accept: `text/vcard; version="4.0", */*`},
		{accept: `text/vcard; version="2.1", text/vcard; version=" 4.0 "`, wantConverted: true},
		{accept: `text/vcard; version="4.0"; q=0, text/vcard; version="2.1"`, wantErr: errVCardConversionRefused},
		{accept: `text/vcard; version="4.0"; q=0, text/vcard; version=4.0`, wantConverted: true},
		{accept: `text/vcard; q=0, text/vcard; version="2.1"`, wantErr: errVCardConversionRefused},
		{accept: "application/json", wantErr: errVCardConversionRefused},
	} {
		t.Run(tc.accept, func(t *testing.T) {
			data, converted, err := vcardDataForAccept(context.Background(), stored, tc.accept)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("err %v, want %v", err, tc.wantErr)
			}
			if err != nil {
				return
			}
			if converted != tc.wantConverted {
				t.Fatalf("converted %v, want %v", converted, tc.wantConverted)
			}
			if !converted && data != stored {
				t.Errorf("served %q, want the stored card verbatim", data)
			}
			if converted && !strings.Contains(data, "VERSION:4.0") {
				t.Errorf("served %q, want the 4.0 card", data)
			}
		})
	}
}
