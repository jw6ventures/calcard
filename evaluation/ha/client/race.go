package main

import (
	"fmt"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"
)

// race is TEST-5: conflicting writes placed on different replicas at once.
func race(pods []string, duration time.Duration) {
	rep := newReport()
	password := must(must(signIn(pods[0], pods[1])).issueAppPassword(pods[2], pods[0], "race"))
	home := must(makeCalendar(pods[0], password, "race-"+suffix()))
	other := must(makeCalendar(pods[1], password, "race-other-"+suffix()))
	conditionalPuts(rep, pods, password, home)
	locks(rep, pods, password, home)
	moves(rep, pods, password, home, other)
	propertyWrites(rep, pods, password, home)
	syncDuringWrites(rep, pods, password, must(makeCalendar(pods[2], password, "race-sync-"+suffix())), duration)
	rep.finish()
}

// together runs one call per replica at the same moment.
func together(pods []string, call func(i int, pod string) reply) []reply {
	out := make([]reply, len(pods))
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i, pod := range pods {
		wg.Go(func() { <-start; out[i] = call(i, pod) })
	}
	close(start)
	wg.Wait()
	return out
}

func successes(rs []reply) (n, last int) {
	last = -1
	for i, r := range rs {
		if r.ok() {
			n, last = n+1, i
		}
	}
	return n, last
}

func noServerErrors(rep *report, name string, rs []reply) {
	for _, r := range rs {
		rep.check(name+": no 5xx", r.err == nil && r.status < 500, "%s", r)
	}
}

func conditionalPuts(rep *report, pods []string, password, home string) {
	for round := range 100 {
		path := fmt.Sprintf("%sput-%d.ics", home, round)
		uid := fmt.Sprintf("put-%d-%s", round, home)
		text := func(phase string, i int) string { return fmt.Sprintf("%s by %d", phase, i) }

		rs := together(pods, func(i int, pod string) reply {
			return send(pod, "PUT", path, event(uid, text("created", i)), basic(password, headers{"If-None-Match": "*"}))
		})
		n, _ := successes(rs)
		rep.check("PUT If-None-Match: exactly one creates", n == 1, "%d succeeded: %v", n, rs)
		noServerErrors(rep, "PUT If-None-Match", rs)

		etag := send(pods[round%len(pods)], "GET", path, "", basic(password, nil)).header.Get("ETag")
		rs = together(pods, func(i int, pod string) reply {
			return send(pod, "PUT", path, event(uid, text("updated", i)), basic(password, headers{"If-Match": etag}))
		})
		n, winner := successes(rs)
		rep.check("PUT If-Match: exactly one updates", n == 1, "%d succeeded: %v", n, rs)
		noServerErrors(rep, "PUT If-Match", rs)
		for _, pod := range pods {
			r := send(pod, "GET", path, "", basic(password, nil))
			rep.check("PUT If-Match: every replica serves the winner", strings.Contains(r.body, text("updated", winner)), "%s", r)
		}

		sharedUID := fmt.Sprintf("uid-%d-%s", round, home)
		rs = together(pods, func(i int, pod string) reply {
			return send(pod, "PUT", fmt.Sprintf("%suid-%d-%d.ics", home, round, i), event(sharedUID, "same uid"), basic(password, nil))
		})
		n, _ = successes(rs)
		rep.check("PUT of one UID under three names: exactly one stored", n == 1, "%d succeeded: %v", n, rs)
		noServerErrors(rep, "PUT of one UID", rs)
	}
}

const lockBody = `<lockinfo xmlns="DAV:"><lockscope><exclusive/></lockscope><locktype><write/></locktype><owner>ha</owner></lockinfo>`

func locks(rep *report, pods []string, password, home string) {
	for round := range 40 {
		path := fmt.Sprintf("%slock-%d.ics", home, round)
		uid := fmt.Sprintf("lock-%d-%s", round, home)
		r := send(pods[0], "PUT", path, event(uid, "before"), basic(password, nil))
		rep.check("LOCK: setup", r.ok(), "%s", r)
		rs := together(pods, func(_ int, pod string) reply {
			return send(pod, "LOCK", path, lockBody, basic(password, headers{"Timeout": "Second-600", "Content-Type": "application/xml"}))
		})
		n, holder := successes(rs)
		noServerErrors(rep, "LOCK", rs)
		if !rep.check("LOCK exclusive: exactly one granted", n == 1, "%d granted: %v", n, rs) {
			continue
		}
		token := rs[holder].header.Get("Lock-Token")
		withToken := headers{"If": "(" + token + ")"}
		for i, pod := range pods {
			r = send(pod, "PUT", path, event(uid, "intruder"), basic(password, nil))
			rep.check("LOCK held via one replica: write without token refused by all", r.status == http.StatusLocked, "%s", r)
			r = send(pod, "DELETE", path, "", basic(password, nil))
			rep.check("LOCK held via one replica: delete without token refused by all", r.status == http.StatusLocked, "%s", r)
			r = send(pod, "PUT", path, event(uid, fmt.Sprintf("holder %d", i)), basic(password, withToken))
			rep.check("LOCK held via one replica: write with token accepted by all", r.ok(), "%s", r)
		}
		r = send(pods[(holder+1)%len(pods)], "UNLOCK", path, "", basic(password, headers{"Lock-Token": token}))
		rep.check("UNLOCK via another replica", r.ok(), "%s", r)
		r = send(pods[(holder+2)%len(pods)], "PUT", path, event(uid, "after"), basic(password, nil))
		rep.check("write after UNLOCK via a third replica", r.ok(), "%s", r)
	}
}

func moves(rep *report, pods []string, password, home, other string) {
	exists := func(path string) bool {
		return send(pods[0], "GET", path, "", basic(password, nil)).status == http.StatusOK
	}
	destination := func(path string) headers {
		return basic(password, headers{"Destination": "https://" + publicHost + path, "Overwrite": "F"})
	}
	for round := range 60 {
		source, target := fmt.Sprintf("%smove-%d.ics", home, round), fmt.Sprintf("%smove-%d.ics", other, round)
		uid := fmt.Sprintf("move-%d-%s", round, home)
		r := send(pods[0], "PUT", source, event(uid, "m"), basic(password, nil))
		rep.check("MOVE: setup", r.ok(), "%s", r)
		rs := together(pods[:2], func(i int, pod string) reply {
			if i == 0 {
				return send(pod, "MOVE", source, "", destination(target))
			}
			return send(pod, "DELETE", source, "", basic(password, nil))
		})
		noServerErrors(rep, "MOVE against DELETE", rs)
		n, _ := successes(rs)
		rep.check("MOVE against DELETE: exactly one takes effect", n == 1, "%v", rs)
		rep.check("MOVE against DELETE: result matches the answers",
			!exists(source) && exists(target) == rs[0].ok(), "source=%v target=%v answers=%v", exists(source), exists(target), rs)

		// Opposite directions take the two collections' locks in opposite order.
		a, b := fmt.Sprintf("swap-a-%d.ics", round), fmt.Sprintf("swap-b-%d.ics", round)
		send(pods[0], "PUT", home+a, event("a-"+uid, "a"), basic(password, nil))
		send(pods[0], "PUT", other+b, event("b-"+uid, "b"), basic(password, nil))
		rs = together(pods[:2], func(i int, pod string) reply {
			if i == 0 {
				return send(pod, "MOVE", home+a, "", destination(other+a))
			}
			return send(pod, "MOVE", other+b, "", destination(home+b))
		})
		noServerErrors(rep, "MOVE in opposite directions", rs)
		n, _ = successes(rs)
		rep.check("MOVE in opposite directions: both take effect",
			n == 2 && exists(other+a) && exists(home+b) && !exists(home+a) && !exists(other+b), "%v", rs)
	}
}

func propertyWrites(rep *report, pods []string, password, home string) {
	for round := range 30 {
		rs := together(pods, func(i int, pod string) reply {
			body := fmt.Sprintf(`<propertyupdate xmlns="DAV:" xmlns:X="urn:ha"><set><prop><X:p%d>round-%d</X:p%d></prop></set></propertyupdate>`, i, round, i)
			return send(pod, "PROPPATCH", home, body, basic(password, headers{"Content-Type": "application/xml"}))
		})
		noServerErrors(rep, "PROPPATCH", rs)
		r := send(pods[round%len(pods)], "PROPFIND", home, `<propfind xmlns="DAV:" xmlns:X="urn:ha"><prop><X:p0/><X:p1/><X:p2/></prop></propfind>`,
			basic(password, headers{"Depth": "0", "Content-Type": "application/xml"}))
		rep.check("PROPPATCH of three properties: none lost",
			strings.Count(r.body, fmt.Sprintf(">round-%d<", round)) == len(pods), "%s", r)
	}
}

// syncDuringWrites mirrors a collection by sync token while every replica
// writes to it. A change committed out of token order would be missing from the
// mirror once the writes stop.
func syncDuringWrites(rep *report, pods []string, password, collection string, duration time.Duration) {
	stop := time.Now().Add(duration)
	var writers, readers sync.WaitGroup
	var mu sync.Mutex
	writes := 0
	for w := range 4 * len(pods) {
		writers.Go(func() {
			for i := 0; time.Now().Before(stop); i++ {
				path := fmt.Sprintf("%sw%d-%d.ics", collection, w, rand.IntN(12))
				uid := strings.ReplaceAll(path, "/", "-")
				var r reply
				if rand.IntN(4) == 0 {
					r = send(pods[(w+i)%len(pods)], "DELETE", path, "", basic(password, nil))
				} else {
					r = send(pods[(w+i)%len(pods)], "PUT", path, event(uid, suffix()), basic(password, nil))
				}
				rep.check("sync during writes: writes answered", r.ok() || r.status == http.StatusNotFound, "%s", r)
				if r.ok() {
					mu.Lock()
					writes++
					mu.Unlock()
				}
			}
		})
	}
	mirrors := make([]members, 3)
	tokens := make([]string, 3)
	syncs := 0
	syncOnce := func(m, turn int) {
		changes, token, err := syncCollection(pods[(m+turn)%len(pods)], password, collection, tokens[m])
		if rep.check("sync during writes: sync answered", err == nil, "%v", err) {
			mirrors[m].apply(changes)
			tokens[m] = token
		}
	}
	for m := range mirrors {
		mirrors[m] = members{}
		readers.Go(func() {
			for turn := 0; time.Now().Before(stop); turn++ {
				syncOnce(m, turn)
				mu.Lock()
				syncs++
				mu.Unlock()
			}
		})
	}
	writers.Wait()
	readers.Wait()
	want := must(listMembers(pods[0], password, collection))
	for m := range mirrors {
		syncOnce(m, m)
		rep.check("sync during writes: mirror equals the collection", mirrors[m].diff(want) == "", "%s", mirrors[m].diff(want))
	}
	fmt.Printf("  sync during writes: %d acknowledged writes, %d syncs, %d members at the end\n", writes, syncs, len(want))
}
