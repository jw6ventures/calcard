package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/tls"
	"encoding/hex"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

const (
	publicHost  = "calcard.local"
	ingressAddr = "ingress-nginx-controller.ingress-nginx.svc.cluster.local:443"
	davUser     = "dav-tester@example.test"
	viaIngress  = "ingress"
)

// httpClient never reuses a proxy decision or follows a redirect: every hop is
// a request the scenario places on a replica of its choosing.
var httpClient = &http.Client{
	Timeout:       30 * time.Second,
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true, ServerName: publicHost},
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if strings.HasPrefix(addr, publicHost+":") {
				addr = ingressAddr
			}
			return (&net.Dialer{Timeout: 3 * time.Second}).DialContext(ctx, network, addr)
		},
		MaxIdleConnsPerHost: 200,
	},
}

type reply struct {
	status int
	header http.Header
	body   string
	err    error
}

func (r reply) ok() bool { return r.err == nil && r.status >= 200 && r.status < 300 }

func (r reply) String() string {
	if r.err != nil {
		return "error: " + r.err.Error()
	}
	return fmt.Sprintf("%d %.160q", r.status, r.body)
}

type headers map[string]string

// send places one request on target: a pod IP, or viaIngress. A pod is reached
// over plain HTTP as the ingress would reach it, saying its client leg was TLS.
func send(target, method, path, body string, h headers) reply {
	base := "https://" + publicHost
	if target != viaIngress {
		base = "http://" + target + ":8080"
	}
	req, err := http.NewRequest(method, base+path, bytes.NewReader([]byte(body)))
	if err != nil {
		return reply{err: err}
	}
	req.Host = publicHost
	if target != viaIngress {
		req.Header.Set("X-Forwarded-Proto", "https")
	}
	if method == "PUT" {
		req.Header.Set("Content-Type", map[bool]string{true: "text/vcard", false: "text/calendar"}[strings.HasSuffix(path, ".vcf")])
	}
	for k, v := range h {
		req.Header.Set(k, v)
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		return reply{err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return reply{status: resp.StatusCode, header: resp.Header, body: string(data), err: err}
}

// browser is a cookie jar that is not tied to a host, so one session can be
// carried from replica to replica.
type browser map[string]string

func (b browser) send(target, method, path string, form url.Values) reply {
	h := headers{}
	var cookies []string
	for k, v := range b {
		cookies = append(cookies, k+"="+v)
	}
	if len(cookies) > 0 {
		h["Cookie"] = strings.Join(cookies, "; ")
	}
	if form != nil {
		h["Content-Type"] = "application/x-www-form-urlencoded"
	}
	r := send(target, method, path, form.Encode(), h)
	if r.err == nil {
		for _, c := range (&http.Response{Header: r.header}).Cookies() {
			if c.Value == "" || (!c.Expires.IsZero() && c.Expires.Before(time.Now())) {
				delete(b, c.Name)
				continue
			}
			b[c.Name] = c.Value
		}
	}
	return r
}

func (b browser) csrf(v url.Values) url.Values {
	v.Set("_csrf", b["calcard_csrf"])
	return v
}

// signIn starts the login on one replica and lands the callback on another.
// The mock identity provider accepts any code.
func signIn(loginAt, callbackAt string) (browser, error) {
	b := browser{}
	r := b.send(loginAt, "GET", "/auth/login", nil)
	if r.err != nil || r.status != http.StatusFound {
		return nil, fmt.Errorf("login: %s", r)
	}
	authorize, err := url.Parse(r.header.Get("Location"))
	if err != nil {
		return nil, err
	}
	callback, err := url.Parse(authorize.Query().Get("redirect_uri"))
	if err != nil {
		return nil, err
	}
	q := url.Values{"code": {"any"}, "state": {authorize.Query().Get("state")}}
	r = b.send(callbackAt, "GET", callback.Path+"?"+q.Encode(), nil)
	if r.err != nil || r.status != http.StatusFound || b["calcard_session"] == "" {
		return nil, fmt.Errorf("callback: %s", r)
	}
	return b, nil
}

var tokenValue = regexp.MustCompile(`class="token-value">([^<]+)<`)

func (b browser) issueAppPassword(pageAt, postAt, label string) (string, error) {
	if r := b.send(pageAt, "GET", "/app-passwords", nil); !r.ok() {
		return "", fmt.Errorf("app password page: %s", r)
	}
	r := b.send(postAt, "POST", "/app-passwords", b.csrf(url.Values{"label": {label}}))
	m := tokenValue.FindStringSubmatch(r.body)
	if !r.ok() || m == nil {
		return "", fmt.Errorf("app password form: %s", r)
	}
	return html.UnescapeString(m[1]), nil
}

func basic(password string, extra headers) headers {
	req, _ := http.NewRequest("GET", "http://unused", nil)
	req.SetBasicAuth(davUser, password)
	h := headers{"Authorization": req.Header.Get("Authorization")}
	for k, v := range extra {
		h[k] = v
	}
	return h
}

var digestParam = regexp.MustCompile(`(\w+)="?([^",]+)"?`)

// digestNonce takes the MD5 challenge from one replica.
func digestNonce(target string) (map[string]string, error) {
	r := send(target, "PROPFIND", "/dav/", "", headers{"Depth": "0"})
	for _, c := range r.header.Values("WWW-Authenticate") {
		if strings.HasPrefix(c, "Digest ") && !strings.Contains(c, "SHA-256") {
			p := map[string]string{}
			for _, m := range digestParam.FindAllStringSubmatch(strings.TrimPrefix(c, "Digest "), -1) {
				p[m[1]] = m[2]
			}
			return p, nil
		}
	}
	return nil, fmt.Errorf("no MD5 digest challenge: %s %v", r, r.header.Values("WWW-Authenticate"))
}

func digestHeader(p map[string]string, password, method, uri string, count int) string {
	sum := func(s string) string { h := md5.Sum([]byte(s)); return hex.EncodeToString(h[:]) }
	nc := fmt.Sprintf("%08x", count)
	ha1 := sum(davUser + ":" + p["realm"] + ":" + password)
	response := sum(strings.Join([]string{ha1, p["nonce"], nc, "abcdef0123", "auth", sum(method + ":" + uri)}, ":"))
	return fmt.Sprintf(`Digest username="%s", realm="%s", nonce="%s", uri="%s", algorithm=MD5, qop=auth, nc=%s, cnonce="abcdef0123", response="%s", opaque="%s"`,
		davUser, p["realm"], p["nonce"], uri, nc, response, p["opaque"])
}
