package worktime

import (
	"testing"
	"time"
)

func TestCPUTimeCountsWorkAndNotWaiting(t *testing.T) {
	const wait = 200 * time.Millisecond
	started := CPUTime()
	time.Sleep(wait)
	if spent := CPUTime() - started; spent > wait/2 {
		t.Errorf("waiting %v spent %v of CPU time, want next to none", wait, spent)
	}

	started = CPUTime()
	for elapsed := time.Now(); time.Since(elapsed) < wait; {
		referenceWorkload()
	}
	if spent := CPUTime() - started; spent < 10*time.Millisecond {
		t.Errorf("working for %v spent %v of CPU time, want it counted", wait, spent)
	}
}
