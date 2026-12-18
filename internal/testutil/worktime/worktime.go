// Package worktime scales the wall-clock limits of tests guarding CPU-bound
// recurrence and timezone work to the machine running them. Production bounds
// that work by units, not time; the tests that also time it hold it to limits
// sized on one machine, which a machine with slower cores misses by the same
// proportion its every run of the work does. Limit measures that proportion
// once per test binary on a reference workload and widens each limit by it.
package worktime

import (
	"runtime"
	"sync"
	"testing"
	"time"
)

// referenceWorkloadTime is how long one run of referenceWorkload takes on the
// machine the tests' limits were sized on. That machine was not measured; the
// value is inferred from a Xeon Gold 6130 core where the limits are missed. The
// guarded tests there run 1.1 to 1.4 times their limits (a 200-observance PUT
// 6.8s against 6s, a thousand-observance PUT 11.4s against 8s, a dense
// collection MOVE 18s against 14s), so the reference is taken as the workload's
// time there divided by about 1.3. That time is 40-51ms when the workload runs
// alone and 52-66ms when calibrated inside the dav, ical and ui test binaries,
// where the factor comes to 1.5-1.9; the limits there are 2.2-2.9 times the
// sized ones and 1.6-2.6 times what the tests take, looser than the headroom
// the limits had, though a regression doing four times the work still fails.
const referenceWorkloadTime = 35 * time.Millisecond

// margin covers the run-to-run noise of a calibrated limit.
const margin = 1.5

var (
	calibrate sync.Once
	factor    float64
)

// referenceWorkload stands in for what the guarded tests spend their time on,
// listing recurrence candidates: calendar arithmetic through time.Date and
// AddDate, and a short-lived allocation per candidate kept long enough to give
// the collector the work it has there.
func referenceWorkload() int {
	const candidates = 150_000
	ring := make([][]time.Time, 256)
	day := time.Date(1601, 1, 1, 0, 0, 0, 0, time.UTC)
	kept := 0
	for i := range candidates {
		day = day.AddDate(0, 0, 1)
		start := time.Date(day.Year(), day.Month(), day.Day(), 2, 0, 0, 0, time.UTC)
		batch := make([]time.Time, 0, 4)
		batch = append(batch, start, start.AddDate(0, 1, 0))
		if start.Month() == time.February && start.Day() == 29 && start.Weekday() == time.Monday {
			kept++
		}
		ring[i%len(ring)] = batch
	}
	return kept + len(ring[0])
}

// Factor is how many times slower than the reference machine this one runs the
// reference workload, measured once per test binary as the fastest of several
// runs, each from a collected heap, so a stall in one does not inflate it.
func Factor() float64 {
	calibrate.Do(func() {
		best := time.Duration(1<<63 - 1)
		for range 15 {
			runtime.GC()
			started := time.Now()
			referenceWorkload()
			best = min(best, time.Since(started))
		}
		factor = float64(best) / float64(referenceWorkloadTime)
	})
	return factor
}

// Limit returns limit, sized on the reference machine, scaled to this one:
// limit * max(1, Factor()) * margin. A machine faster than the reference keeps
// the limit with its margin, so a regression that does several times the
// intended work still misses it anywhere.
func Limit(tb testing.TB, limit time.Duration) time.Duration {
	tb.Helper()
	f := Factor()
	scaled := time.Duration(float64(limit) * max(1, f) * margin)
	tb.Logf("work-time factor %.2f: limit %v scaled to %v", f, limit, scaled)
	return scaled
}
