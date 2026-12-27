package main

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"strings"
)

func event(uid, summary string) string {
	return strings.Join([]string{"BEGIN:VCALENDAR", "VERSION:2.0", "PRODID:-//CalCard//HA evaluation//EN",
		"BEGIN:VEVENT", "UID:" + uid, "DTSTAMP:20260101T000000Z", "DTSTART:20260110T100000Z", "DTEND:20260110T110000Z",
		"SUMMARY:" + summary, "END:VEVENT", "END:VCALENDAR", ""}, "\r\n")
}

func contact(uid, name string) string {
	return strings.Join([]string{"BEGIN:VCARD", "VERSION:3.0", "UID:" + uid, "FN:" + name, "N:" + name + ";;;;", "END:VCARD", ""}, "\r\n")
}

type multistatus struct {
	Responses []struct {
		Href     string `xml:"href"`
		Status   string `xml:"status"`
		Propstat []struct {
			Status string `xml:"status"`
			ETag   string `xml:"prop>getetag"`
		} `xml:"propstat"`
	} `xml:"response"`
	SyncToken string `xml:"sync-token"`
}

// members maps href to ETag; a removed member maps to "".
type members map[string]string

func parseMembers(body, collection string) (members, string, error) {
	var ms multistatus
	if err := xml.Unmarshal([]byte(body), &ms); err != nil {
		return nil, "", err
	}
	out := members{}
	for _, r := range ms.Responses {
		if strings.TrimSuffix(r.Href, "/") == strings.TrimSuffix(collection, "/") {
			continue
		}
		if strings.Contains(r.Status, "404") {
			out[r.Href] = ""
			continue
		}
		for _, p := range r.Propstat {
			if strings.Contains(p.Status, "200") {
				out[r.Href] = p.ETag
			}
		}
	}
	return out, ms.SyncToken, nil
}

func listMembers(target, password, collection string) (members, error) {
	r := send(target, "PROPFIND", collection, `<propfind xmlns="DAV:"><prop><getetag/></prop></propfind>`,
		basic(password, headers{"Depth": "1", "Content-Type": "application/xml"}))
	if r.err != nil || r.status != http.StatusMultiStatus {
		return nil, fmt.Errorf("PROPFIND %s: %s", collection, r)
	}
	m, _, err := parseMembers(r.body, collection)
	return m, err
}

func syncCollection(target, password, collection, token string) (members, string, error) {
	r := send(target, "REPORT", collection,
		`<sync-collection xmlns="DAV:"><sync-token>`+token+`</sync-token><sync-level>1</sync-level><prop><getetag/></prop></sync-collection>`,
		basic(password, headers{"Depth": "0", "Content-Type": "application/xml"}))
	if r.err != nil || r.status != http.StatusMultiStatus {
		return nil, "", fmt.Errorf("sync-collection %s: %s", collection, r)
	}
	return parseMembers(r.body, collection)
}

// apply brings a mirror up to date with one sync answer, as a client does.
func (m members) apply(changes members) {
	for href, etag := range changes {
		if etag == "" {
			delete(m, href)
		} else {
			m[href] = etag
		}
	}
}

// diff describes how m differs from want, or returns "".
func (m members) diff(want members) string {
	var out []string
	for href, etag := range want {
		if m[href] != etag {
			out = append(out, fmt.Sprintf("%s: mirror %q, server %q", href, m[href], etag))
		}
	}
	for href := range m {
		if _, ok := want[href]; !ok {
			out = append(out, href+": in mirror, not on server")
		}
	}
	return strings.Join(out, "; ")
}

func makeCalendar(target, password, name string) (string, error) {
	path := "/dav/calendars/" + name + "/"
	if r := send(target, "MKCALENDAR", path, "", basic(password, nil)); !r.ok() {
		return "", fmt.Errorf("MKCALENDAR %s: %s", path, r)
	}
	return path, nil
}

func makeAddressBook(target, password, name string) (string, error) {
	path := "/dav/addressbooks/" + name + "/"
	body := `<mkcol xmlns="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><set><prop><resourcetype><collection/><C:addressbook/></resourcetype></prop></set></mkcol>`
	if r := send(target, "MKCOL", path, body, basic(password, headers{"Content-Type": "application/xml"})); !r.ok() {
		return "", fmt.Errorf("MKCOL %s: %s", path, r)
	}
	return path, nil
}
