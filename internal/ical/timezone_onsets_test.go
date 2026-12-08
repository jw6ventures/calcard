package ical

import (
	"fmt"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// smallObservanceRule is a rule listed from 1981, a few dozen onsets to the
// present, beside the four centuries Exchange's 1601 DTSTART lists.
var smallObservanceRule = struct {
	dtstart time.Time
	rrule   string
}{time.Date(1981, 3, 29, 2, 0, 0, 0, time.UTC), "FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU"}

// requireCacheWithinBudget checks that the cache holds no more than its budget,
// and counts exactly what its listings hold, in the room they have for starts
// (RecurrenceStartLister.Held) rather than the starts they list: the array
// a listing grows into is memory the cache holds, and one it dropped starts
// from does not keep it.
func requireCacheWithinBudget(t *testing.T, onsets *TimezoneOnsets) {
	t.Helper()
	held := 0
	onsets.rules.Range(func(_ observanceRuleKey, rule *listedRule) bool {
		held += ruleCost(rule.key.rrule, rule.listed())
		return true
	})
	if counted := onsets.rules.Held(); counted != held {
		t.Fatalf("the cache counts %d units, its listings hold %d", counted, held)
	}
	if held > onsets.rules.Budget() {
		t.Fatalf("holding %d units, want at most %d", held, onsets.rules.Budget())
	}
}

// readOnset answers a lookup as a reader of the cache does: from a listing
// where one reaches before, and otherwise by walking the rule, which the
// reader does on the work budget of the object it is reading.
func readOnset(onsets *TimezoneOnsets, dtstart, before time.Time, rrule string) (time.Time, bool, bool) {
	if latest, found, listed := onsets.LatestOnOrBefore(dtstart, before, rrule, nil); listed {
		return latest, found, true
	}
	return LatestRecurrenceOnOrBefore(dtstart, before, rrule)
}

// rulesByRecency lists the cached rules, most recently used first.
func rulesByRecency(onsets *TimezoneOnsets) []*listedRule {
	var rules []*listedRule
	onsets.rules.Range(func(_ observanceRuleKey, rule *listedRule) bool {
		rules = append(rules, rule)
		return true
	})
	return rules
}

// A rule whose listing out to the instant asked would outgrow the whole budget
// lists only what the budget holds beside its text. The instant is answered by
// walking the rule, and a listing that stops before the present is not kept,
// so the cache stays within its budget whichever rules it held before.
func TestTimezoneOnsetsListNoMoreOfARuleThanTheBudgetHolds(t *testing.T) {
	const budget = 256
	before := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	rule := exchangeStandardRule
	if want := ruleCost(rule.rrule, 2026-1601); want <= budget {
		t.Fatalf("the rule's listing to %v costs %d units, want it to outgrow the %d-unit budget", before, want, budget)
	}
	onsets := NewTimezoneOnsets(budget)
	ask := func(dtstart time.Time, rrule string) {
		t.Helper()
		want, wantFound, wantComplete := LatestRecurrenceOnOrBefore(dtstart, before, rrule)
		got, found, complete := readOnset(onsets, dtstart, before, rrule)
		if !got.Equal(want) || found != wantFound || complete != wantComplete {
			t.Fatalf("latest(%v) = %v, %t, %t, want %v, %t, %t", dtstart, got, found, complete, want, wantFound, wantComplete)
		}
		requireCacheWithinBudget(t, onsets)
	}

	ask(rule.dtstart, rule.rrule)
	ask(smallObservanceRule.dtstart, smallObservanceRule.rrule)
	ask(rule.dtstart, rule.rrule)
	ask(rule.dtstart, rule.rrule)

	key := observanceRuleKey{seconds: rule.dtstart.Unix(), rrule: rule.rrule}
	cached, ok := onsets.rules.Get(key)
	if !ok {
		t.Fatal("the rule was not cached")
	}
	if !cached.walked || cached.listed() != 0 {
		t.Fatalf("the rule holds %d onsets, walked %v; want a listing that stopped centuries short of the instant dropped", cached.listed(), cached.walked)
	}
	if walks := onsets.walks.Load(); walks != 3 {
		t.Fatalf("walked the rule %d times, want once for each lookup past what it lists", walks)
	}
}

// A lookup marks its rule most recently used before listing it, but other
// lookups can mark theirs after it, so the rule a listing grows can be the
// least recently used when its growth is charged. The rules used since are
// evicted for it, rather than the cache stopping at the rule it is charging
// while still over its budget.
func TestTimezoneOnsetsChargeAGrowingRuleThatOthersWereUsedSince(t *testing.T) {
	const budget = 256
	onsets := NewTimezoneOnsets(budget)
	before := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	rule := exchangeStandardRule

	growing := onsets.rule(observanceRuleKey{seconds: rule.dtstart.Unix(), rrule: rule.rrule})
	onsets.rule(observanceRuleKey{seconds: smallObservanceRule.dtstart.Unix(), rrule: smallObservanceRule.rrule})
	if rules := rulesByRecency(onsets); len(rules) != 2 || rules[1] != growing {
		t.Fatal("the growing rule is not the least recently used")
	}
	growing.latest(onsets, rule.dtstart, before, nil)
	requireCacheWithinBudget(t, onsets)
	if rules := rulesByRecency(onsets); len(rules) == 0 || rules[0] != growing {
		t.Fatal("the rule just listed is not the most recently used")
	}
}

// A rule that can select no onset of its own has its DTSTART as its only onset
// from the moment it is read, before any listing is asked for, and the cache
// counts that onset like any other.
func TestTimezoneOnsetsCountTheOnsetARuleStartsWith(t *testing.T) {
	onsets := NewTimezoneOnsets(MaxHeldOnsets)
	dtstart := time.Date(1996, 3, 29, 2, 0, 0, 0, time.UTC)
	const selectsNothing = "FREQ=YEARLY;BYMONTH=3;BYMONTHDAY=29;BYSETPOS=5"
	before := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	got, found, listed := onsets.LatestOnOrBefore(dtstart, before, selectsNothing, nil)
	if !found || !listed || !got.Equal(dtstart) {
		t.Fatalf("latest = %v, %t, %t, want the DTSTART alone, listed", got, found, listed)
	}
	if cached := onsets.rules.Len(); cached != 1 {
		t.Fatalf("cached %d rules, want the one asked about", cached)
	}
	requireCacheWithinBudget(t, onsets)
}

// A rule denser than yearly, written from Exchange's 1601 DTSTART, holds more
// onsets before the present than one rule may list, so its listing from the
// DTSTART stops centuries short of the instants asked.
//
// Without COUNT, the rule is answered by searching back from each instant, in
// a few microseconds, so that listing is dropped and the rule held at the cost
// of its text. A counted rule can only be followed forward from its DTSTART,
// so walking it costs centuries of it per instant: its instants are answered
// from a window listed from shortly before the first, which goes on to answer
// those after it.
func TestTimezoneOnsetsAnswerADenseRulesInstantsWithoutListingItFromItsDTSTART(t *testing.T) {
	dtstart := time.Date(1601, 1, 1, 2, 0, 0, 0, time.UTC)
	start := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC)
	resolve := func(t *testing.T, onsets *TimezoneOnsets, rrule string) {
		t.Helper()
		for i := range 1000 {
			before := start.AddDate(0, 6*i, 0).Add(time.Duration(i) * 7 * time.Hour)
			want, wantFound, wantComplete := LatestRecurrenceOnOrBefore(dtstart, before, rrule)
			got, found, complete := readOnset(onsets, dtstart, before, rrule)
			if !got.Equal(want) || found != wantFound || complete != wantComplete {
				t.Fatalf("latest(%v) = %v, %t, %t, want %v, %t, %t", before, got, found, complete, want, wantFound, wantComplete)
			}
		}
		requireCacheWithinBudget(t, onsets)
	}

	t.Run("without COUNT", func(t *testing.T) {
		const monthly = "FREQ=MONTHLY;BYDAY=1SU"
		onsets := NewTimezoneOnsets(MaxHeldOnsets)
		resolve(t, onsets, monthly)
		rule, ok := onsets.rules.Get(observanceRuleKey{seconds: dtstart.Unix(), rrule: monthly})
		if !ok || !rule.walked || rule.listed() != 0 {
			t.Errorf("cached %+v, want the rule held without a listing", rule)
		}
		if relists := onsets.relists.Load(); relists != 0 {
			t.Errorf("listed the rule afresh %d times", relists)
		}
	})
	t.Run("counted", func(t *testing.T) {
		const monthly = "FREQ=MONTHLY;BYDAY=1SU;COUNT=100000"
		onsets := NewTimezoneOnsets(MaxHeldOnsets)
		resolve(t, onsets, monthly)
		if walks := onsets.walks.Load(); walks > 2 {
			t.Errorf("walked the rule %d times for 1000 lookups, want them answered from listings", walks)
		}
		// Each window reaches maxListedOnsetsPerRule months, some 170 years,
		// past the instant it was listed for.
		if relists := onsets.relists.Load(); relists > 8 {
			t.Errorf("listed the rule afresh %d times over 500 years", relists)
		}
	})
}

// A counted rule so dense that even a window kept from shortly before the
// instant asked cannot reach it within a listing's limit and work keeps no
// window, and is not listed again for every lookup: the instants past its
// listing from the DTSTART are walked, as LatestRecurrenceOnOrBefore walks
// them.
func TestTimezoneOnsetsWalkARuleNoListingCanReach(t *testing.T) {
	onsets := NewTimezoneOnsets(MaxHeldOnsets)
	dtstart := time.Date(1601, 1, 1, 2, 0, 0, 0, time.UTC)
	const hourly = "FREQ=HOURLY;COUNT=100000000"
	for year := 2000; year < 2005; year++ {
		before := time.Date(year, 6, 1, 0, 0, 0, 0, time.UTC)
		want, wantFound, wantComplete := LatestRecurrenceOnOrBefore(dtstart, before, hourly)
		got, found, complete := readOnset(onsets, dtstart, before, hourly)
		if !got.Equal(want) || found != wantFound || complete != wantComplete {
			t.Fatalf("latest(%v) = %v, %t, %t, want %v, %t, %t", before, got, found, complete, want, wantFound, wantComplete)
		}
	}
	if relists := onsets.relists.Load(); relists > 1 {
		t.Errorf("listed the rule afresh %d times, want at most once before giving up on listing it", relists)
	}
	rule, ok := onsets.rules.Get(observanceRuleKey{seconds: dtstart.Unix(), rrule: hourly})
	if !ok || rule.window != nil || !rule.windowless {
		t.Errorf("cached %+v, want the rule held without a window", rule)
	}
	requireCacheWithinBudget(t, onsets)
}

// A lookup that starves partway through listing a rule leaves the shared cache
// able to answer exactly as an unstarved one does: the rule's next lookup, on
// work of its own, finishes the listing without counting again the starts the
// starved one had listed. The rule is counted and holds several starts a period,
// which the over-count of a period listed twice would shift.
func TestTimezoneOnsetsStarvedPartwayAnswerAsAnUnstarvedCacheDoes(t *testing.T) {
	dtstart := time.Date(2000, 3, 5, 2, 0, 0, 0, time.UTC)
	const rrule = "FREQ=YEARLY;BYMONTH=3,10;BYDAY=1SU,-1SU;COUNT=12"
	before := time.Date(2002, 12, 1, 0, 0, 0, 0, time.UTC)
	want := time.Date(2002, 10, 27, 2, 0, 0, 0, time.UTC)

	for _, units := range []int{0, 3, 6, 9, 12, 20, 40} {
		onsets := NewTimezoneOnsets(MaxHeldOnsets)
		starved := NewObservanceWork(NewRequestWork(nil, units))
		onsets.LatestOnOrBefore(dtstart, before, rrule, starved)
		for _, work := range []*ObservanceWork{NewObservanceWork(nil), nil} {
			got, found, listed := onsets.LatestOnOrBefore(dtstart, before, rrule, work)
			if !listed || !found || !got.Equal(want) {
				t.Fatalf("after a lookup on %d units, latest = %v, %t, %t; want %v", units, got, found, listed, want)
			}
		}
		requireCacheWithinBudget(t, onsets)
	}
}

// A window listed afresh that the reading cannot afford leaves the window the
// rule already holds in place, rather than discarding a listing that is still
// right for the lookups it answers. Over pools from nothing to enough, some
// starve the new window after the old one has reached its limit, and the rule
// never ends up without a window it held, unless the listing was found
// hopeless.
func TestTimezoneOnsetsKeepTheWindowARelistingCouldNotAfford(t *testing.T) {
	dtstart := time.Date(1601, 1, 1, 2, 0, 0, 0, time.UTC)
	const monthly = "FREQ=MONTHLY;BYDAY=1SU;COUNT=100000"
	key := observanceRuleKey{seconds: dtstart.Unix(), rrule: monthly}
	kept := 0
	for units := 0; units <= 60_000; units += 250 {
		onsets := NewTimezoneOnsets(MaxHeldOnsets)
		if _, _, listed := onsets.LatestOnOrBefore(dtstart, time.Date(1900, 6, 1, 0, 0, 0, 0, time.UTC), monthly, NewObservanceWork(nil)); !listed {
			t.Fatal("the first lookup was not answered from a window")
		}
		rule, _ := onsets.rules.Get(key)
		window := rule.window
		if window == nil {
			t.Fatal("the rule holds no window to keep")
		}
		poor := NewObservanceWork(NewRequestWork(nil, units))
		onsets.LatestOnOrBefore(dtstart, time.Date(2100, 6, 1, 0, 0, 0, 0, time.UTC), monthly, poor)
		if rule.window == nil && !rule.windowless {
			t.Fatalf("a lookup on %d units left the rule without the window it held", units)
		}
		if rule.window == window && onsets.relists.Load() == 2 {
			kept++
		}
		requireCacheWithinBudget(t, onsets)
	}
	if kept == 0 {
		t.Error("no pool starved a new window with the old one still held; the test no longer reaches the case")
	}
}

// exchangeStandardRule is the STANDARD observance rule Exchange ships, which
// the cache tests ask about as every Outlook-zoned resource does.
var exchangeStandardRule = struct {
	dtstart time.Time
	rrule   string
}{time.Date(1601, 1, 1, 2, 0, 0, 0, time.UTC), "FREQ=YEARLY;INTERVAL=1;BYDAY=1SU;BYMONTH=11"}

// One value far in the future -- a stored DTSTART in the year 4000 can come
// first in a collection -- asks for more onsets than a rule may list. The
// listing stops at its limit, and every instant before that, which is every
// present-day instant, is still answered from it rather than by walking the
// rule.
func TestTimezoneOnsetsKeepWhatAFarFutureLookupListed(t *testing.T) {
	onsets := NewTimezoneOnsets(MaxHeldOnsets)
	rule := exchangeStandardRule
	for _, before := range []time.Time{
		time.Date(4000, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 11, 1, 2, 0, 0, 0, time.UTC),
	} {
		want, wantFound, wantComplete := LatestRecurrenceOnOrBefore(rule.dtstart, before, rule.rrule)
		got, found, complete := readOnset(onsets, rule.dtstart, before, rule.rrule)
		if !got.Equal(want) || found != wantFound || complete != wantComplete {
			t.Fatalf("latest(%v) = %v, %t, %t, want %v, %t, %t", before, got, found, complete, want, wantFound, wantComplete)
		}
	}
	if walks := onsets.walks.Load(); walks != 1 {
		t.Fatalf("walked the rule %d times, want once, for the instant past the listing alone", walks)
	}
}

// The cache keeps a bounded number of onsets across every rule. A burst of
// distinct rules -- a resource can ship a zone of its own under every TZID it
// names -- pushes out the least recently used, and a rule that every other
// resource shares is listed again the next time it is asked for rather than
// left to be walked for the rest of the server's life.
func TestTimezoneOnsetsEvictTheLeastRecentlyUsedRule(t *testing.T) {
	const budget = 4096
	onsets := NewTimezoneOnsets(budget)
	rule := exchangeStandardRule
	before := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	ask := func(dtstart time.Time, rrule string) {
		t.Helper()
		want, _, _ := LatestRecurrenceOnOrBefore(dtstart, before, rrule)
		if got, found, complete := readOnset(onsets, dtstart, before, rrule); !found || !complete || !got.Equal(want) {
			t.Fatalf("latest(%v, %q) = %v, %t, %t, want %v", dtstart, rrule, got, found, complete, want)
		}
	}

	ask(rule.dtstart, rule.rrule)
	for i := 0; i < 500; i++ {
		ask(time.Date(1990, 3, 25, 2, 0, 0, 0, time.UTC).Add(time.Duration(i)*time.Minute), "FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU")
		if held := onsets.rules.Held(); held > budget {
			t.Fatalf("holding %d units after %d rules, want at most %d", held, i+1, budget)
		}
	}
	key := observanceRuleKey{seconds: rule.dtstart.Unix(), rrule: rule.rrule}
	if _, ok := onsets.rules.Get(key); ok {
		t.Fatal("the shared rule outlived five hundred more recently used ones")
	}
	ask(rule.dtstart, rule.rrule)
	if _, ok := onsets.rules.Get(key); !ok {
		t.Fatal("the shared rule was not listed again")
	}
	if walks := onsets.walks.Load(); walks != 0 {
		t.Fatalf("walked a rule %d times, want every lookup answered from a listing", walks)
	}
}

// A rule's RRULE text is held for as long as the rule is, so the cache charges
// it alongside the rule's onsets. A burst of rules carrying long text -- a
// resource can repeat a BY value as often as its size allows -- holds no more
// than the budget, and a rule whose text alone outweighs the whole budget is
// answered by walking it rather than cached at all.
func TestTimezoneOnsetsChargeEachRuleItsText(t *testing.T) {
	const budget = 4096
	onsets := NewTimezoneOnsets(budget)
	before := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	onsetBytes := int(reflect.TypeFor[time.Time]().Size())
	ask := func(dtstart time.Time, rrule string) {
		t.Helper()
		want, _, _ := LatestRecurrenceOnOrBefore(dtstart, before, rrule)
		if got, found, complete := readOnset(onsets, dtstart, before, rrule); !found || !complete || !got.Equal(want) {
			t.Fatalf("latest(%v) = %v, %t, %t, want %v", dtstart, got, found, complete, want)
		}
	}

	long := "FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU;BYHOUR=" + strings.Repeat("2,", 5000) + "2"
	for i := 0; i < 100; i++ {
		ask(time.Date(1990, 3, 25, 2, 0, 0, 0, time.UTC).Add(time.Duration(i)*time.Minute), long)
		text := 0
		onsets.rules.Range(func(key observanceRuleKey, _ *listedRule) bool {
			text += len(key.rrule)
			return true
		})
		if text > budget*onsetBytes {
			t.Fatalf("holding %d bytes of rule text after %d rules, want at most the %d bytes the budget's onsets would take", text, i+1, budget*onsetBytes)
		}
	}

	onsets = NewTimezoneOnsets(budget)
	oversized := "FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU;BYHOUR=" + strings.Repeat("2,", budget*onsetBytes) + "2"
	ask(time.Date(1990, 3, 25, 2, 0, 0, 0, time.UTC), oversized)
	if onsets.rules.Len() != 0 || onsets.rules.Held() != 0 {
		t.Fatalf("cached %d rules holding %d units, want a rule larger than the budget left uncached", onsets.rules.Len(), onsets.rules.Held())
	}
	if walks := onsets.walks.Load(); walks != 1 {
		t.Fatalf("walked %d times, want the uncached rule walked once", walks)
	}
}

// Every value an instance carries in a zone is resolved through the cache, so a
// lookup the listing already answers is the hot path of every report over a
// zoned series. It allocates nothing: the rule is found by the text it was read
// with, which is copied only when a rule is first cached.
func TestTimezoneOnsetsAnswerAListedInstantWithoutAllocating(t *testing.T) {
	onsets := NewTimezoneOnsets(MaxHeldOnsets)
	rule := exchangeStandardRule
	before := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	if _, found, listed := onsets.LatestOnOrBefore(rule.dtstart, before, rule.rrule, nil); !found || !listed {
		t.Fatal("the rule did not resolve")
	}
	if allocs := testing.AllocsPerRun(100, func() {
		onsets.LatestOnOrBefore(rule.dtstart, before.Add(time.Hour), rule.rrule, nil)
	}); allocs != 0 {
		t.Fatalf("a listed lookup allocated %v times, want none", allocs)
	}
}

// A series' expansion lists where its zone skips local times a year at a time,
// and a span the listing already holds is read off it: no walk, no pass of the
// rule, no allocation.
func TestTimezoneOnsetsListASpanTheListingHoldsWithoutAllocating(t *testing.T) {
	onsets := NewTimezoneOnsets(MaxHeldOnsets)
	rule := exchangeStandardRule
	after := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	through := after.AddDate(1, 0, 0)
	starts, listed := onsets.StartsBetween(rule.dtstart, after, through, rule.rrule, nil)
	if want := time.Date(2026, 11, 1, 2, 0, 0, 0, time.UTC); !listed || len(starts) != 1 || !starts[0].Equal(want) {
		t.Fatalf("starts in 2026 = %v, %t, want [%v] listed", starts, listed, want)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		onsets.StartsBetween(rule.dtstart, after.Add(time.Hour), through, rule.rrule, nil)
	}); allocs != 0 {
		t.Fatalf("a listed span allocated %v times, want none", allocs)
	}
	if walks := onsets.walks.Load(); walks != 0 {
		t.Fatalf("left %d spans to the reader, want every one read off the listing", walks)
	}
}

// A listing that halted is not listed again for a later instant: the listing
// would stop at the same place, after costing what walking costs, every time an
// instant past it came up. Instants before the halt are still answered from it.
func TestTimezoneOnsetsDoNotRetryAHaltedListing(t *testing.T) {
	onsets := NewTimezoneOnsets(MaxHeldOnsets)
	dtstart := time.Date(1900, 3, 11, 2, 0, 0, 0, time.UTC)
	const monthly = "FREQ=MONTHLY;BYDAY=2SU"
	// A horizon past 2026 holds more monthly onsets than one rule may list.
	listed := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	past := time.Date(2150, 6, 1, 0, 0, 0, 0, time.UTC)

	for _, before := range []time.Time{listed, past, time.Date(1910, 6, 1, 0, 0, 0, 0, time.UTC), past.AddDate(1, 0, 0)} {
		want, wantFound, wantComplete := LatestRecurrenceOnOrBefore(dtstart, before, monthly)
		got, found, complete := readOnset(onsets, dtstart, before, monthly)
		if !got.Equal(want) || found != wantFound || complete != wantComplete {
			t.Fatalf("latest(%v) = %v, %t, %t, want %v, %t, %t", before, got, found, complete, want, wantFound, wantComplete)
		}
	}
	rule, ok := onsets.rules.Get(observanceRuleKey{seconds: dtstart.Unix(), rrule: monthly})
	if !ok {
		t.Fatal("the rule was not cached")
	}
	if held := rule.lister.Held(); held < maxListedOnsetsPerRule || held > 2*maxListedOnsetsPerRule {
		t.Fatalf("the listing has room for %d onsets, want the %d a rule may keep, and the room they grow into", held, maxListedOnsetsPerRule)
	}
	if walks := onsets.walks.Load(); walks != 2 {
		t.Fatalf("walked the rule %d times, want twice, once for each instant past the listing", walks)
	}
}

// Concurrent lookups of one rule grow its listing one after another, and the
// charge each records has to be the size of the listing as it ends up rather
// than as it stood when that lookup grew it: a smaller charge landing last
// would leave the cache holding more than it counts, and past its budget.
func TestTimezoneOnsetsChargeWhatEachListingHolds(t *testing.T) {
	onsets := NewTimezoneOnsets(MaxHeldOnsets)
	rules := []struct {
		dtstart time.Time
		rrule   string
	}{
		exchangeStandardRule,
		{time.Date(1601, 1, 1, 2, 0, 0, 0, time.UTC), "FREQ=YEARLY;INTERVAL=1;BYDAY=2SU;BYMONTH=3"},
		{time.Date(1601, 1, 1, 2, 0, 0, 0, time.UTC), "FREQ=MONTHLY;BYDAY=1SU"},
	}
	// Each lookup reaches past the last one's horizon, so nearly every one
	// grows its rule's listing.
	var befores []time.Time
	for year := 1650; year < 3600; year += sharedOnsetHorizonYears + 1 {
		befores = append(befores, time.Date(year, 6, 1, 0, 0, 0, 0, time.UTC))
	}
	workers := 4 * runtime.GOMAXPROCS(0)

	for round := 0; round < 50; round++ {
		var wg sync.WaitGroup
		for worker := 0; worker < workers; worker++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := range befores {
					for _, rule := range rules {
						onsets.LatestOnOrBefore(rule.dtstart, befores[min(i+worker%3, len(befores)-1)], rule.rrule, nil)
					}
				}
			}()
		}
		wg.Wait()

		held := 0
		onsets.rules.Range(func(_ observanceRuleKey, rule *listedRule) bool {
			held += ruleCost(rule.key.rrule, rule.listed())
			return true
		})
		if counted := onsets.rules.Held(); counted != held {
			t.Fatalf("round %d: the cache counts %d units, its listings hold %d", round, counted, held)
		}
		requireCacheWithinBudget(t, onsets)
		onsets = NewTimezoneOnsets(MaxHeldOnsets)
	}
}

// Every report, PUT and COPY or MOVE shares the cache, so lookups of one rule
// and of rules that evict each other arrive at once. The Exchange rule's
// listing to the present outgrows the whole budget by itself, and the cache
// stays within it after every lookup, whichever finishes last.
func TestTimezoneOnsetsServeConcurrentLookups(t *testing.T) {
	onsets := NewTimezoneOnsets(256)
	before := time.Date(2026, 6, 1, 0, 0, 0, 0, time.UTC)
	rules := []struct {
		dtstart time.Time
		rrule   string
	}{exchangeStandardRule}
	for i := 0; i < 20; i++ {
		rules = append(rules, struct {
			dtstart time.Time
			rrule   string
		}{time.Date(1981, 3, 29, 2, i, 0, 0, time.UTC), "FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU"})
	}
	want := make([]time.Time, len(rules))
	for i, rule := range rules {
		want[i], _, _ = LatestRecurrenceOnOrBefore(rule.dtstart, before, rule.rrule)
	}

	var wg sync.WaitGroup
	failures := make(chan string, 2*8*len(rules))
	for worker := 0; worker < 8; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range rules {
				rule := rules[(i+worker)%len(rules)]
				got, found, complete := readOnset(onsets, rule.dtstart, before, rule.rrule)
				if expected := want[(i+worker)%len(rules)]; !found || !complete || !got.Equal(expected) {
					failures <- fmt.Sprintf("latest(%v) = %v, %t, %t, want %v", rule.dtstart, got, found, complete, expected)
				}
				if held, budget := onsets.rules.Held(), onsets.rules.Budget(); held > budget {
					failures <- fmt.Sprintf("holding %d units after a lookup, want at most %d", held, budget)
				}
			}
		}()
	}
	wg.Wait()
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
	requireCacheWithinBudget(t, onsets)
}
