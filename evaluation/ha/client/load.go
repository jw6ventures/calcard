package main

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

type failure struct {
	at   time.Time
	what string
}

// load is the traffic behind TEST-7, 8 and 9: DAV writes and reads through the
// ingress with no client retry, so every failure a client would see is counted.
// Afterwards every acknowledged write is read back.
func load(duration time.Duration) {
	password := must(must(signIn(viaIngress, viaIngress)).issueAppPassword(viaIngress, viaIngress, "load"))
	collection := must(makeCalendar(viaIngress, password, "load-"+suffix()))
	fmt.Println("READY", time.Now().UTC().Format(time.RFC3339Nano))

	var mu sync.Mutex
	var failures []failure
	acknowledged := map[string]string{}
	var successTimes []time.Time
	total, slowest := 0, time.Duration(0)
	record := func(method string, began time.Time, r reply, good bool) {
		mu.Lock()
		defer mu.Unlock()
		total++
		slowest = max(slowest, time.Since(began))
		if good {
			successTimes = append(successTimes, time.Now())
			return
		}
		what := fmt.Sprintf("%s %d", method, r.status)
		if r.err != nil {
			what = method + " " + r.err.Error()[strings.LastIndex(r.err.Error(), ": ")+1:]
		}
		failures = append(failures, failure{time.Now(), what})
	}

	stop := time.Now().Add(duration)
	var wg sync.WaitGroup
	for w := range 12 {
		wg.Go(func() {
			for i := 0; time.Now().Before(stop); i++ {
				path := fmt.Sprintf("%sw%d-%d.ics", collection, w, i)
				text := fmt.Sprintf("payload-%d-%d", w, i)
				began := time.Now()
				r := send(viaIngress, "PUT", path, event(strings.ReplaceAll(path, "/", "-"), text), basic(password, nil))
				record("PUT", began, r, r.ok())
				if r.ok() {
					mu.Lock()
					acknowledged[path] = text
					mu.Unlock()
				}
				began = time.Now()
				r = send(viaIngress, "PROPFIND", collection, "", basic(password, headers{"Depth": "0"}))
				record("PROPFIND", began, r, r.status == http.StatusMultiStatus)
				time.Sleep(20 * time.Millisecond)
			}
		})
	}
	wg.Wait()

	kinds := map[string]int{}
	for _, f := range failures {
		kinds[f.what]++
	}
	fmt.Printf("requests=%d failed=%d slowest=%s\n", total, len(failures), slowest.Round(time.Millisecond))
	for k, n := range kinds {
		fmt.Printf("  failed %dx %s\n", n, k)
	}
	if len(failures) > 0 {
		fmt.Printf("failures from %s to %s\n", failures[0].at.UTC().Format("15:04:05.000"), failures[len(failures)-1].at.UTC().Format("15:04:05.000"))
	}
	sort.Slice(successTimes, func(i, j int) bool { return successTimes[i].Before(successTimes[j]) })
	var gap time.Duration
	var gapAt time.Time
	for i := 1; i < len(successTimes); i++ {
		if d := successTimes[i].Sub(successTimes[i-1]); d > gap {
			gap, gapAt = d, successTimes[i-1]
		}
	}
	fmt.Printf("longest gap without a success=%s starting %s\n", gap.Round(time.Millisecond), gapAt.UTC().Format("15:04:05.000"))

	lost := 0
	var checks sync.WaitGroup
	slots := make(chan struct{}, 24)
	for path, text := range acknowledged {
		slots <- struct{}{}
		checks.Go(func() {
			defer func() { <-slots }()
			r := send(viaIngress, "GET", path, "", basic(password, nil))
			if strings.Contains(r.body, text) {
				return
			}
			mu.Lock()
			defer mu.Unlock()
			if lost++; lost <= 3 {
				fmt.Println("  LOST", path, r)
			}
		})
	}
	checks.Wait()
	fmt.Printf("acknowledged writes=%d lost=%d\n", len(acknowledged), lost)
}

// limit is the rate-limit half of TEST-10. One client asks as fast as it can,
// of one replica and then of the fleet, and counts what is admitted.
func limit(pods []string, duration time.Duration) {
	run := func(name string, targets []string) {
		var mu sync.Mutex
		admitted, refused, other := 0, 0, 0
		began := time.Now()
		var wg sync.WaitGroup
		for w := range 60 {
			wg.Go(func() {
				for i := w; time.Since(began) < duration; i++ {
					// An unauthenticated OPTIONS costs no database work, and the
					// limiter sits in front of it.
					r := send(targets[i%len(targets)], "OPTIONS", "/dav/", "", nil)
					mu.Lock()
					switch {
					case r.ok():
						admitted++
					case r.status == http.StatusTooManyRequests:
						refused++
					default:
						other++
					}
					mu.Unlock()
				}
			})
		}
		wg.Wait()
		elapsed := time.Since(began).Seconds()
		one := 100 + 20*elapsed
		fmt.Printf("%-16s admitted=%d refused(429)=%d other=%d in %.1fs; one bucket allows %.0f, %d buckets allow %.0f\n",
			name, admitted, refused, other, elapsed, one, len(pods), float64(len(pods))*one)
	}
	run("one replica", pods[:1])
	time.Sleep(6 * time.Second) // refill the 100-token bucket
	run("through ingress", []string{viaIngress})
}

// busy is the connection half of TEST-10: enough concurrent reads on every
// replica to fill its pool, while run.sh counts sessions in PostgreSQL.
func busy(pods []string, duration time.Duration) {
	password := must(must(signIn(pods[0], pods[0])).issueAppPassword(pods[0], pods[0], "busy"))
	collection := must(makeCalendar(pods[0], password, "busy-"+suffix()))
	for i := range 200 {
		r := send(pods[i%len(pods)], "PUT", fmt.Sprintf("%s%d.ics", collection, i), event(fmt.Sprintf("busy-%d-%s", i, collection), "b"), basic(password, nil))
		if !r.ok() {
			fmt.Println("setup PUT:", r)
		}
	}
	fmt.Println("READY")
	stop := time.Now().Add(duration)
	statuses := map[int]int{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, pod := range pods {
		for w := range 80 {
			wg.Go(func() {
				for i := 0; time.Now().Before(stop); i++ {
					var r reply
					if w%2 == 0 {
						r = send(pod, "PROPFIND", collection, "", basic(password, headers{"Depth": "1"}))
					} else {
						r = send(pod, "PUT", fmt.Sprintf("%s%d.ics", collection, w), event(fmt.Sprintf("busy-%d-%s", w, collection), suffix()), basic(password, nil))
					}
					mu.Lock()
					statuses[r.status]++
					mu.Unlock()
				}
			})
		}
	}
	wg.Wait()
	fmt.Println("answers by status:", statuses)
}
