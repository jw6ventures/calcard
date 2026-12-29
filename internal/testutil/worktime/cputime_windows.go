package worktime

import (
	"fmt"
	"syscall"
	"time"
)

// CPUTime is the user and kernel CPU time this process has spent so far, on
// every thread: the garbage collector's work and that of any other goroutine
// running are included.
func CPUTime() time.Duration {
	process, err := syscall.GetCurrentProcess()
	if err != nil {
		panic(fmt.Sprintf("worktime: current process: %v", err))
	}
	var created, exited, kernel, user syscall.Filetime
	if err := syscall.GetProcessTimes(process, &created, &exited, &kernel, &user); err != nil {
		panic(fmt.Sprintf("worktime: process times: %v", err))
	}
	return filetimeDuration(kernel) + filetimeDuration(user)
}

// filetimeDuration reads a FILETIME holding a span, counted in 100ns units.
// Filetime.Nanoseconds reads one as a date and shifts it to the Unix epoch.
func filetimeDuration(span syscall.Filetime) time.Duration {
	units := int64(span.HighDateTime)<<32 | int64(span.LowDateTime)
	return time.Duration(units) * 100
}
