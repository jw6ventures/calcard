package ical

import (
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/jw6ventures/calcard/internal/lru"
)

const (
	// maxListedOnsetsPerRule bounds the onsets each listing of one observance
	// rule keeps. A yearly rule from Exchange's 1601 DTSTART reaches past 2100
	// well inside it; a denser rule keeps what fits, and an instant past that
	// is answered from a window listed around it where the rule is counted
	// (listedRule.latest), and otherwise not listed.
	maxListedOnsetsPerRule = 2048
	// MaxHeldOnsets bounds what the cache keeps across every rule, counted in
	// the room its listings have for onsets rather than the onsets they list,
	// about three megabytes. Real zone definitions share a few hundred
	// rules, each a few hundred onsets long.
	MaxHeldOnsets = 1 << 17
	// onsetRuleOverhead is what one cached rule is charged beyond its onsets
	// and its RRULE text, so rules that list nothing still count against
	// MaxHeldOnsets and cannot grow the cache without bound.
	onsetRuleOverhead = 16
	// onsetBytes is the size of one listed onset, the unit a rule's RRULE text
	// is charged in.
	onsetBytes = int(unsafe.Sizeof(time.Time{}))
	// sharedOnsetHorizonYears is how far past the instant that asked a rule's
	// onsets are listed, so the next instant resolved through it -- usually the
	// next instance of a series -- is answered from the same listing.
	sharedOnsetHorizonYears = 50
	// onsetListingMarginYears is how far before the instant that asked a
	// listing started again from an instant keeps onsets, so the instants
	// just before it -- the same instant read on the other scale a
	// definition's offsets are read on, or an earlier instance -- are answered
	// from the same listing.
	onsetListingMarginYears = 1
)

// sharedTimezoneOnsets serves every VTIMEZONE observance lookup the server
// makes. RFC 4791 §4.1 has every resource carry its own copy of each zone it
// uses, so a collection repeats the same few rules in every resource, and
// without the cache each instance of each series would walk them again from the
// observance's DTSTART -- four centuries for the 1601 DTSTART Exchange writes.
// A rule's onsets depend on nothing but its DTSTART and RRULE, so one listing
// serves every report, PUT and COPY or MOVE that meets the rule, whichever
// resource or zone name it arrives under.
var sharedTimezoneOnsets = NewTimezoneOnsets(MaxHeldOnsets)

// SharedTimezoneOnsets is the observance onset cache the process reads every
// stored VTIMEZONE through, so each rule is listed once however many readers
// meet it.
func SharedTimezoneOnsets() ObservanceOnsets {
	return sharedTimezoneOnsets
}

// TimezoneOnsets is a least-recently-used cache of observance rule listings,
// bounded by the onsets it holds. An entry pushed out is listed again the next
// time it is asked for, so a burst of distinct rules costs listings rather than
// locking out the rules every other resource shares.
//
// A question no listing answers is left to the reader, which walks the rule on
// the work budget of the object it is reading (ObservanceWork), so one
// object whose rules every listing misses spends its own budget and no more.
// Building or extending a listing is the reading's work too: the lookup that
// causes it passes the reading's ObservanceWork, which pays for it and, through
// it, the pool of the request. A lookup a listing answers costs nothing, and a
// listing the reading cannot afford is left unmade rather than held against its
// rule, so a later reading with work of its own makes it. A nil cache lists
// nothing.
type TimezoneOnsets struct {
	rules *lru.Cache[observanceRuleKey, *listedRule]

	// lookups and walks count the questions asked and those the listings could
	// not answer, which the reader walked, and relists the listings started
	// again from an instant, so tests can tell the work done apart from the
	// time it took.
	lookups atomic.Int64
	walks   atomic.Int64
	relists atomic.Int64
}

// observanceRuleKey identifies an observance rule by its DTSTART and RRULE. The
// DTSTART is held as Unix seconds and nanoseconds, which unlike a nanosecond
// count reach back to 1601; observance values are always read as UTC.
type observanceRuleKey struct {
	seconds     int64
	nanoseconds int
	rrule       string
}

// listedRule is one cached rule. Its lister is created and extended under its
// own lock, so concurrent lookups of one rule list it once and lookups of
// different rules do not wait on each other. A lookup holding a rule's lock may
// take the cache's, never the reverse.
type listedRule struct {
	key observanceRuleKey

	mu     sync.Mutex
	lister *RecurrenceStartLister
	// window lists a counted rule from shortly before an instant lister
	// cannot reach, when one has been asked about; windowless reports that a
	// window kept from such an instant could not reach it either, so instants
	// past lister are walked.
	window     *RecurrenceStartLister
	windowless bool
	// walked reports that the rule keeps no listing and every lookup is left
	// to the reader to walk: a rule without COUNT whose listing from the
	// DTSTART stopped before the present, which the reader answers by
	// searching back from the instant.
	walked bool
}

// listed is how many onsets the rule's listings have room for, which is what
// they occupy. The caller holds the rule's lock, or has not yet handed the rule
// to any other lookup.
func (r *listedRule) listed() int {
	held := 0
	if r.lister != nil {
		held += r.lister.Held()
	}
	if r.window != nil {
		held += r.window.Held()
	}
	return held
}

// NewTimezoneOnsets returns an empty cache holding at most budget onsets.
func NewTimezoneOnsets(budget int) *TimezoneOnsets {
	// The RRULE was read out of a calendar object and shares its memory, so
	// the key a rule is cached under, and listed from, is a copy: holding the
	// original would keep the whole object.
	cloneKey := func(key observanceRuleKey) observanceRuleKey {
		key.rrule = strings.Clone(key.rrule)
		return key
	}
	// The cache charges a rule when it is added, before any lookup holds it,
	// and again from charge, under the rule's lock; listed is read in both.
	cost := func(key observanceRuleKey, rule *listedRule) int {
		return ruleCost(key.rrule, rule.listed())
	}
	return &TimezoneOnsets{rules: lru.New(budget, cost, cloneKey)}
}

var _ ObservanceOnsets = (*TimezoneOnsets)(nil)

// LatestOnOrBefore answers what LatestRecurrenceOnOrBefore answers for
// the same arguments, from a listing of the rule's onsets where one reaches
// before. listed is false where none does.
func (o *TimezoneOnsets) LatestOnOrBefore(dtstart, before time.Time, rrule string, work *ObservanceWork) (latest time.Time, found, listed bool) {
	if before.Before(dtstart) {
		return time.Time{}, false, true
	}
	if o == nil {
		return time.Time{}, false, false
	}
	o.lookups.Add(1)
	if ruleCost(rrule, 1) > o.rules.Budget() {
		// The rule could not be cached with even its DTSTART listed without
		// exceeding the budget on its own.
		o.walks.Add(1)
		return time.Time{}, false, false
	}
	rule := o.rule(observanceRuleKey{seconds: dtstart.Unix(), nanoseconds: dtstart.Nanosecond(), rrule: rrule})
	if latest, found, listed = rule.latest(o, dtstart, before, work); !listed {
		o.walks.Add(1)
	}
	return latest, found, listed
}

// StartsBetween lists the rule's starts after after and at or before through,
// leaving out the DTSTART, from a listing that holds them all, extending it
// as LatestOnOrBefore does. listed is false where none does. The starts are
// the listing's own and must not be modified.
func (o *TimezoneOnsets) StartsBetween(dtstart, after, through time.Time, rrule string, work *ObservanceWork) (starts []time.Time, listed bool) {
	if !through.After(dtstart) || !through.After(after) {
		return nil, true
	}
	if o == nil {
		return nil, false
	}
	o.lookups.Add(1)
	if ruleCost(rrule, 1) > o.rules.Budget() {
		o.walks.Add(1)
		return nil, false
	}
	rule := o.rule(observanceRuleKey{seconds: dtstart.Unix(), nanoseconds: dtstart.Nanosecond(), rrule: rrule})
	if starts, listed = rule.between(o, dtstart, after, through, work); !listed {
		o.walks.Add(1)
	}
	return starts, listed
}

// rule is the cache entry for key, created if absent, marked most recently
// used.
func (o *TimezoneOnsets) rule(key observanceRuleKey) *listedRule {
	return o.rules.GetOrAdd(key, func(key observanceRuleKey) *listedRule {
		return &listedRule{key: key}
	})
}

// charge records what rule's listing now holds, and evicts the least recently
// used rules until the cache is back within its budget. The rule is marked most
// recently used again, since lookups of other rules may have marked theirs
// since it was marked, so the rules evicted to make room for it are the ones
// used least recently besides it; it is evicted itself only if it alone exceeds
// the budget, which a listing kept to listLimit never does. A rule that was
// evicted while it was being listed is not charged again. The caller holds the
// rule's lock.
func (o *TimezoneOnsets) charge(rule *listedRule) {
	o.rules.Recharge(rule.key, rule)
}

// listLimit is the most onsets a listing of rule may hold beside held, what
// the rule's other listing holds: what one listing may keep, and no more than
// fits in the budget beside the rule's text and that listing, so that a rule
// listed from a distant DTSTART cannot hold the cache past its budget.
// Instants past the listings are left to the reader.
func (o *TimezoneOnsets) listLimit(rule *listedRule, held int) int {
	return min(maxListedOnsetsPerRule, o.rules.Budget()-ruleCost(rule.key.rrule, held))
}

// countedRule reports whether rrule ends by COUNT.
func countedRule(rrule string) bool {
	_, counted := RRuleParam(rrule, "COUNT")
	return counted
}

// ruleCost is what a cached rule with this RRULE text and room for held onsets
// is charged against the cache's budget.
func ruleCost(rrule string, held int) int {
	return onsetRuleOverhead + (len(rrule)+onsetBytes-1)/onsetBytes + held
}

// latest answers from the rule's listings, extending them to before and some
// way past where they can. listed is false when none answers before, which the
// caller then walks the rule for.
//
// A listing from the DTSTART keeps at most listLimit onsets, which for a rule
// denser than yearly from Exchange's 1601 DTSTART stops short of the present.
// Past it, the reader walks a rule without COUNT back from the instant, which
// for a zone's rules takes microseconds, so a listing that stops before the
// present is dropped and the rule held at the cost of its text; with many such
// rules the cache would otherwise list and evict them in turn. A counted rule
// can only be walked forward from its DTSTART, so its instants past the listing
// are answered from a window listed from shortly before the first of them,
// replaced when a later instant passes it; an instant before the window's
// start is left to the reader.
//
// A listing that changed is charged before the rule's lock is let go, so two
// lookups growing it in turn cannot record their sizes out of order.
func (r *listedRule) latest(cache *TimezoneOnsets, dtstart, before time.Time, work *ObservanceWork) (latest time.Time, found, listed bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.latestLocked(cache, dtstart, before, work)
}

// between lists the starts in (after, through] from whichever of the rule's
// listings holds them all, once latest has extended them to through.
func (r *listedRule) between(cache *TimezoneOnsets, dtstart, after, through time.Time, work *ObservanceWork) ([]time.Time, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, _, listed := r.latestLocked(cache, dtstart, through, work); !listed {
		return nil, false
	}
	for _, listing := range []*RecurrenceStartLister{r.lister, r.window} {
		if listing == nil {
			continue
		}
		if starts, ok := listing.StartsBetween(after, through); ok {
			return starts, true
		}
	}
	return nil, false
}

// latestLocked is latest for a caller holding the rule's lock.
//
// Building or extending a listing is charged to work, the reading that asked.
// A listing the reading could not afford -- work's request pool ran out, as
// opposed to the rule exceeding what one evaluation may spend -- records
// nothing about the rule: not walked, not windowless, and no listing dropped,
// because none of those is a fact about the rule. A listing that was started
// keeps the periods it completed and nothing of the one it was in, so the next
// reading with budget of its own lists it to the starts an unstarved one would.
func (r *listedRule) latestLocked(cache *TimezoneOnsets, dtstart, before time.Time, work *ObservanceWork) (latest time.Time, found, listed bool) {
	if r.walked {
		return time.Time{}, false, false
	}
	// A new listing can start out holding the DTSTART, which the cache has not
	// yet counted.
	previous := 0
	if r.lister == nil {
		lister := NewRecurrenceStartLister(dtstart, r.key.rrule, work)
		if lister == nil {
			return time.Time{}, false, false
		}
		r.lister = lister
	} else {
		previous = r.listed()
	}
	// listing reports that this lookup listed, replaced or dropped a listing,
	// which marks the rule most recently used again even where it ends up
	// holding what it held before.
	listing := false
	defer func() {
		if listing || r.listed() != previous {
			cache.charge(r)
		}
	}()
	horizon := before.AddDate(sharedOnsetHorizonYears, 0, 0)
	windowHeld := 0
	if r.window != nil {
		windowHeld = r.window.Held()
	}
	if !r.lister.Covers(before) {
		listing = true
		if r.lister.ListThrough(horizon, cache.listLimit(r, windowHeld), work); r.lister.Starved() {
			return time.Time{}, false, false
		}
	}
	if latest, found, listed = r.lister.LatestOnOrBefore(before); listed || r.windowless {
		return latest, found, listed
	}
	if !countedRule(r.key.rrule) {
		if !r.lister.Covers(time.Now()) {
			r.lister, r.walked = nil, true
		}
		return time.Time{}, false, false
	}
	if r.window != nil {
		if !r.window.Covers(before) {
			listing = true
			if r.window.ListThrough(horizon, cache.listLimit(r, r.lister.Held()), work); r.window.Starved() {
				return time.Time{}, false, false
			}
		}
		if latest, found, listed = r.window.LatestOnOrBefore(before); listed || r.window.Covers(before) {
			return latest, found, listed
		}
	}
	window := NewRecurrenceStartListerFrom(dtstart, r.key.rrule, before.AddDate(-onsetListingMarginYears, 0, 0), work)
	if window == nil {
		return time.Time{}, false, false
	}
	listing = true
	cache.relists.Add(1)
	if window.ListThrough(horizon, cache.listLimit(r, r.lister.Held()), work); window.Starved() {
		// The window the rule holds is still right for the instants it reaches.
		return time.Time{}, false, false
	}
	r.window = window
	if latest, found, listed = r.window.LatestOnOrBefore(before); !listed {
		r.window, r.windowless = nil, true
	}
	return latest, found, listed
}

// OnsetCacheStats is a snapshot of a TimezoneOnsets cache, for tests: the
// questions asked, those walked and the listings restarted, and the rules held,
// what they hold against the budget, how many keep a listing and how many are
// left to the reader.
type OnsetCacheStats struct {
	Lookups, Walks, Relists int64
	Rules, Held, Budget     int
	Listed, Withheld        int
}

// Stats snapshots the cache. It reads rule fields without their locks, so it
// may be called only while no lookup is running.
func (o *TimezoneOnsets) Stats() OnsetCacheStats {
	s := OnsetCacheStats{
		Lookups: o.lookups.Load(),
		Walks:   o.walks.Load(),
		Relists: o.relists.Load(),
		Rules:   o.rules.Len(),
		Held:    o.rules.Held(),
		Budget:  o.rules.Budget(),
	}
	o.rules.Range(func(_ observanceRuleKey, rule *listedRule) bool {
		if rule.lister != nil && rule.listed() > 0 {
			s.Listed++
		}
		if rule.walked || rule.windowless {
			s.Withheld++
		}
		return true
	})
	return s
}
