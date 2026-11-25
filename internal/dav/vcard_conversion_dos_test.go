package dav

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

// conversionTimeBudget is generous: linear work finishes in a small fraction of
// it even on a loaded machine, while the quadratic merging it replaced needs
// many times as long for the same card.
const conversionTimeBudget = 3 * time.Second

func cardWithManyParameters(count int) string {
	var line strings.Builder
	line.WriteString("X-A")
	for i := 0; i < count; i++ {
		fmt.Fprintf(&line, ";P%d=v", i)
	}
	line.WriteString(":value")
	return buildVCard("3.0", "UID:u", "FN:x", "N:x;;;;", line.String())
}

func cardWithOneParameterOfManyValues(count int) string {
	values := make([]string, count)
	for i := range values {
		values[i] = fmt.Sprintf("v%d", i)
	}
	return buildVCard("3.0", "UID:u", "FN:x", "N:x;;;;", "X-A;P="+strings.Join(values, ",")+":value")
}

func TestConvertVCardVersionIsLinearInTheParametersOfALine(t *testing.T) {
	const count = 100_000
	for name, card := range map[string]string{
		"distinct parameters":     cardWithManyParameters(count),
		"values of one parameter": cardWithOneParameterOfManyValues(count),
	} {
		t.Run(name, func(t *testing.T) {
			started := time.Now()
			got, ok := convertVCardVersion(card, "4.0")
			if elapsed := time.Since(started); elapsed > conversionTimeBudget {
				t.Fatalf("converting a line of %d parameters took %v, over %v", count, elapsed, conversionTimeBudget)
			}
			if !ok || !strings.Contains(got, "VERSION:4.0") {
				t.Fatalf("conversion refused or incomplete: ok=%v", ok)
			}
		})
	}
}

func TestConvertVCardVersionKeepsParameterOrderOnOutput(t *testing.T) {
	line := "X-A;P3=c;P1=a;P2=b;P1=again,more;P0=z:value"
	got, ok := convertVCardVersion(buildVCard("3.0", "FN:x", "N:x;;;;", line), "4.0")
	if !ok {
		t.Fatal("conversion refused")
	}
	if want := "X-A;P3=c;P1=a,again,more;P2=b;P0=z:value"; !strings.Contains(got, want) {
		t.Errorf("converted line is not %q:\n%s", want, got)
	}
}

func TestConvertVCardVersionStopsWhenTheRequestIsCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	started := time.Now()
	_, err := convertVCardVersionContext(ctx, cardWithManyParameters(50_000), "4.0")
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("error = %v, want context.Canceled", err)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Errorf("a cancelled conversion ran for %v", elapsed)
	}

	lines := make([]string, 20_000)
	for i := range lines {
		lines[i] = fmt.Sprintf("X-L%d:v", i)
	}
	if _, err := convertVCardVersionContext(ctx, buildVCard("3.0", lines...), "4.0"); !errors.Is(err, context.Canceled) {
		t.Fatalf("many short lines: error = %v, want context.Canceled", err)
	}
}

func TestConvertVCardVersionContextDistinguishesRefusalFromCancellation(t *testing.T) {
	_, err := convertVCardVersionContext(context.Background(), buildVCard("2.1", "FN:x"), "4.0")
	if err == nil || errors.Is(err, context.Canceled) {
		t.Fatalf("a card that cannot be converted: error = %v", err)
	}
}
