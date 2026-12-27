package main

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// spread is TEST-4: every step of a flow lands on a different replica, then the
// same flows run through the ingress.
func spread(pods []string) {
	rep := newReport()
	routes := [][]string{}
	for i := range pods {
		routes = append(routes, append(append([]string{}, pods[i:]...), pods[:i]...))
	}
	for range 5 {
		routes = append(routes, []string{viaIngress, viaIngress, viaIngress})
	}
	for n, at := range routes {
		kind := "replica to replica"
		if at[0] == viaIngress {
			kind = "through ingress"
		}
		b, err := signIn(at[0], at[1])
		if !rep.check("sign-in: login and callback, "+kind, err == nil, "%v", err) {
			continue
		}
		password, err := b.issueAppPassword(at[2], at[0], fmt.Sprintf("spread-%d", n))
		rep.check("CSRF form: page and submit, "+kind, err == nil, "%v", err)
		forged := b.send(at[1], "POST", "/app-passwords", url.Values{"label": {"x"}, "_csrf": {"wrong"}})
		rep.check("CSRF form: wrong token refused, "+kind, forged.status == http.StatusForbidden, "%s", forged)
		webPages(rep, kind, b, at)
		if err != nil {
			continue
		}
		for _, target := range at {
			r := send(target, "PROPFIND", "/dav/", "", basic(password, headers{"Depth": "0"}))
			rep.check("Basic PROPFIND, "+kind, r.status == http.StatusMultiStatus, "%s", r)
		}
		digest(rep, kind, password, at)
		syncCycle(rep, "CalDAV sync cycle, "+kind, password, at, makeCalendar, ".ics", event)
		syncCycle(rep, "CardDAV sync cycle, "+kind, password, at, makeAddressBook, ".vcf", contact)
	}
	rep.finish()
}

func webPages(rep *report, kind string, b browser, at []string) {
	name := "web-" + suffix()
	r := b.send(at[0], "POST", "/calendars", b.csrf(url.Values{"name": {name}}))
	rep.check("web: create calendar, "+kind, r.status == http.StatusFound || r.status == http.StatusSeeOther, "%s", r)
	r = b.send(at[1], "GET", "/calendars", nil)
	rep.check("web: next replica lists it, "+kind, r.ok() && strings.Contains(r.body, name), "%s", r)
	for i, page := range []string{"/", "/calendars/all", "/addressbooks", "/sessions", "/settings", "/birthdays"} {
		r = b.send(at[i%len(at)], "GET", page, nil)
		rep.check("web: pages, "+kind, r.ok(), "%s: %s", page, r)
	}
}

func digest(rep *report, kind, password string, at []string) {
	challenge, err := digestNonce(at[0])
	if !rep.check("Digest: challenge, "+kind, err == nil, "%v", err) {
		return
	}
	propfind := func(target string, count int) reply {
		return send(target, "PROPFIND", "/dav/", "", headers{"Depth": "0",
			"Authorization": digestHeader(challenge, password, "PROPFIND", "/dav/", count)})
	}
	r := propfind(at[1], 1)
	rep.check("Digest: nonce from one replica accepted by another, "+kind, r.status == http.StatusMultiStatus, "%s", r)
	r = propfind(at[2], 1)
	rep.check("Digest: replay refused by a third replica, "+kind, r.status == http.StatusUnauthorized, "%s", r)
	r = propfind(at[0], 2)
	rep.check("Digest: next count accepted by the issuer, "+kind, r.status == http.StatusMultiStatus, "%s", r)
}

// syncCycle creates, changes and removes members on rotating replicas and
// requires each sync, on the next replica, to report exactly what changed.
func syncCycle(rep *report, name, password string, at []string,
	create func(target, password, name string) (string, error), ext string, object func(uid, text string) string) {
	turn := 0
	next := func() string { turn++; return at[turn%len(at)] }
	collection, err := create(at[0], password, "cycle-"+suffix())
	if !rep.check(name, err == nil, "%v", err) {
		return
	}
	mirror := members{}
	token := ""
	step := func(what string, wantChanges int) {
		changes, newToken, err := syncCollection(next(), password, collection, token)
		if !rep.check(name, err == nil, "%s: %v", what, err) {
			return
		}
		rep.check(name, len(changes) == wantChanges, "%s: %d changes, want %d", what, len(changes), wantChanges)
		mirror.apply(changes)
		token = newToken
		actual, err := listMembers(next(), password, collection)
		rep.check(name, err == nil && mirror.diff(actual) == "", "%s: %v %s", what, err, mirror.diff(actual))
	}
	put := func(i int, text string) {
		uid := fmt.Sprintf("%s-%d", strings.Trim(strings.ReplaceAll(collection, "/", "-"), "-"), i)
		r := send(next(), "PUT", fmt.Sprintf("%sm%d%s", collection, i, ext), object(uid, text), basic(password, nil))
		rep.check(name, r.ok(), "PUT: %s", r)
	}
	step("empty", 0)
	for i := range 9 {
		put(i, "first")
	}
	step("created", 9)
	for i := range 4 {
		put(i, "second")
	}
	r := send(next(), "DELETE", collection+"m8"+ext, "", basic(password, nil))
	rep.check(name, r.ok(), "DELETE: %s", r)
	step("changed", 5)
	step("quiet", 0)
	r = send(next(), "GET", collection+"m0"+ext, "", basic(password, nil))
	rep.check(name, r.ok() && strings.Contains(r.body, "second"), "GET after PUT elsewhere: %s", r)
}
