//go:build unix

package worktime

import (
	"fmt"
	"syscall"
	"time"
)

// CPUTime is the user and system CPU time this process has spent so far, on
// every thread: the garbage collector's work and that of any other goroutine
// running are included.
func CPUTime() time.Duration {
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		panic(fmt.Sprintf("worktime: getrusage: %v", err))
	}
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}
