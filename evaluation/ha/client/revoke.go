package main

import (
	"fmt"
	"net/http"
	"net/url"
	"regexp"
)

var revokeForm = regexp.MustCompile(`action="/app-passwords/(\d+)"`)

// revoke is TEST-6. Every replica has the credential cached before one of them
// revokes it, and the very next request to each must be refused.
func revoke(pods []string) {
	rep := newReport()
	admin := must(signIn(pods[0], pods[0]))
	probe := func(pod, password string) reply {
		return send(pod, "PROPFIND", "/dav/", "", basic(password, headers{"Depth": "0"}))
	}
	for round := range 15 {
		at := pods[round%len(pods)]
		password := must(admin.issueAppPassword(at, at, fmt.Sprintf("revoke-%d", round)))
		// The list is newest first or not depending on the page, so the new
		// row is found as the highest ID.
		page := admin.send(at, "GET", "/app-passwords", nil)
		newest := 0
		for _, m := range revokeForm.FindAllStringSubmatch(page.body, -1) {
			var id int
			_, _ = fmt.Sscan(m[1], &id)
			newest = max(newest, id)
		}
		for range 2 {
			for _, pod := range pods {
				r := probe(pod, password)
				rep.check("app password accepted before revocation", r.status == http.StatusMultiStatus, "%s", r)
			}
		}
		r := admin.send(at, "POST", fmt.Sprintf("/app-passwords/%d/revoke", newest), admin.csrf(url.Values{}))
		rep.check("revocation submitted", r.status == http.StatusFound || r.status == http.StatusSeeOther, "%s", r)
		for _, pod := range pods {
			r := probe(pod, password)
			rep.check("app password refused by every replica on its next request", r.status == http.StatusUnauthorized, "%s", r)
		}

		other := must(signIn(pods[(round+1)%len(pods)], at))
		for _, pod := range pods {
			r := other.send(pod, "GET", "/settings", nil)
			rep.check("session accepted before revocation", r.ok(), "%s", r)
		}
		r = admin.send(at, "POST", "/sessions/"+other["calcard_session"]+"/revoke", admin.csrf(url.Values{}))
		rep.check("session revocation submitted", r.status == http.StatusFound || r.status == http.StatusSeeOther, "%s", r)
		for _, pod := range pods {
			r := other.send(pod, "GET", "/settings", nil)
			rep.check("session refused by every replica on its next request",
				r.status == http.StatusFound && r.header.Get("Location") == "/auth/login", "%s", r)
		}
	}
	rep.finish()
}
