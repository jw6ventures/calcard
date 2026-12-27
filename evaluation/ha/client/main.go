// Command client drives the multi-replica scenarios from inside the cluster,
// where it can address each replica directly as well as through the ingress.
// See evaluation/ha/README.md.
package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

// report counts checks; it is safe for concurrent use.
type report struct {
	mu     sync.Mutex
	passed map[string]int
	failed map[string]int
	names  []string
}

func newReport() *report { return &report{passed: map[string]int{}, failed: map[string]int{}} }

func (r *report) check(name string, ok bool, detail string, args ...any) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.passed[name]+r.failed[name] == 0 {
		r.names = append(r.names, name)
	}
	if ok {
		r.passed[name]++
		return true
	}
	r.failed[name]++
	if r.failed[name] <= 3 {
		fmt.Printf("  FAIL %s: %s\n", name, fmt.Sprintf(detail, args...))
	}
	return false
}

func (r *report) finish() {
	failures := 0
	for _, n := range r.names {
		verdict := "PASS"
		if r.failed[n] > 0 {
			verdict = "FAIL"
			failures++
		}
		fmt.Printf("%s  %-62s ok=%d failed=%d\n", verdict, n, r.passed[n], r.failed[n])
	}
	if failures > 0 {
		os.Exit(1)
	}
}

func must[T any](v T, err error) T {
	if err != nil {
		fmt.Println("ABORT", err)
		os.Exit(2)
	}
	return v
}

func main() {
	if len(os.Args) < 2 {
		fmt.Println("usage: client idle|route|spread|race|revoke|load|limit|busy -pods ip,ip,ip [-seconds n]")
		os.Exit(2)
	}
	flags := flag.NewFlagSet(os.Args[1], flag.ExitOnError)
	podList := flags.String("pods", "", "pod IPs, comma separated")
	seconds := flags.Int("seconds", 20, "how long timed scenarios run")
	_ = flags.Parse(os.Args[2:])
	pods := strings.Split(*podList, ",")
	duration := time.Duration(*seconds) * time.Second

	switch os.Args[1] {
	case "idle":
		time.Sleep(1<<63 - 1) // a bare select{} is a deadlock to the runtime
	case "route":
		if r := send(viaIngress, "OPTIONS", "/dav/", "", nil); r.header.Get("DAV") == "" {
			os.Exit(1)
		}
	case "spread":
		spread(pods)
	case "race":
		race(pods, duration)
	case "revoke":
		revoke(pods)
	case "load":
		load(duration)
	case "limit":
		limit(pods, duration)
	case "busy":
		busy(pods, duration)
	default:
		fmt.Println("unknown scenario", os.Args[1])
		os.Exit(2)
	}
}

func suffix() string { return fmt.Sprintf("%d", time.Now().UnixNano()) }
