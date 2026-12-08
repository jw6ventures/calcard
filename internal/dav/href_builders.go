package dav

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

// multiGetFallbackHref picks the DAV:href to report for a multiget entry that
// could not be resolved: the normalized path when there is one, otherwise the
// raw requested href, and the collection path as a last resort. A DAV:response
// must always carry a href, even for an href the server could not parse.
func multiGetFallbackHref(rawHref, cleanHref, collectionPath string) string {
	if cleanHref != "" {
		return cleanHref
	}
	if trimmed := trimHrefFraming(rawHref); trimmed != "" {
		return trimmed
	}
	return collectionPath
}

// ensureCollectionHref returns p with the trailing slash collection hrefs use.
func ensureCollectionHref(p string) string {
	if !strings.HasSuffix(p, "/") {
		return p + "/"
	}
	return p
}

func eventResourceName(ev store.Event) string {
	if ev.ResourceName != "" {
		return ev.ResourceName
	}
	return ev.UID
}

// deletedResourceName is the name a tombstone frees, read as the member it
// records was named.
func deletedResourceName(tombstone store.DeletedResource) string {
	if tombstone.ResourceName != "" {
		return tombstone.ResourceName
	}
	return tombstone.UID
}

func contactResourceName(contact store.Contact) string {
	if contact.ResourceName != "" {
		return contact.ResourceName
	}
	return contact.UID
}

// calendarObjectHref and addressObjectHref name one object resource inside a
// collection. A resource name comes from the last path segment of the PUT that
// created it, so it can hold a character no URI path segment may carry
// literally; RFC 4918 §8.3 makes DAV:href a URI, so it is percent-encoded here.
// Every PROPFIND and REPORT goes through these two, because a client matches
// the hrefs one of them returns against the hrefs another returns for the same
// resource.
func calendarObjectHref(collectionHref, resourceName string) string {
	return objectHref(collectionHref, resourceName, ".ics")
}

func addressObjectHref(collectionHref, resourceName string) string {
	return objectHref(collectionHref, resourceName, ".vcf")
}

func objectHref(collectionHref, resourceName, extension string) string {
	return strings.TrimSuffix(collectionHref, "/") + "/" + url.PathEscape(resourceName) + extension
}

// requestCollectionHref is the href of the collection the decoded, cleaned
// Request-URI path names or holds a member of, in the Request-URI's own
// spelling of that collection, percent-encoded (RFC 3986 §2.1). The responses
// to a request are rooted at it so that they name what the client asked for:
// RFC 4918 §8.3 has the client resolve them against the Request-URI, and
// dav4jvm reads a response as the collection's own only when its href equals
// the request URL, and as a member only when it shares the request's path.
func requestCollectionHref(cleanPath string) string {
	target := parseDAVTarget(cleanPath)
	prefix := prefixForDomain(target.Domain)
	switch {
	case prefix == "":
		return ensureCollectionHref(escapeDAVPath(cleanDAVPath(cleanPath)))
	case target.CollectionSegment == "":
		return prefix + "/"
	}
	return escapeDAVPath(prefix+"/"+target.CollectionSegment) + "/"
}

// requestObjectHref is the href naming the object resource at the decoded,
// cleaned Request-URI path, spelled as the request spelled it: a member
// segment the request wrote with %2F keeps it.
func requestObjectHref(ctx context.Context, cleanPath string) string {
	if target := parsedDAVTarget(ctx, cleanPath); target.Resource {
		return requestCollectionHref(cleanPath) + url.PathEscape(target.MemberSegment)
	}
	return escapeDAVPath(cleanDAVPath(cleanPath))
}

// requestResourceHref is the href naming the resource the decoded, cleaned
// Request-URI path names, in the request's spelling: an object resource's path
// as it is, any other resource's with the trailing slash RFC 4918 §5.2 gives a
// collection.
func requestResourceHref(ctx context.Context, cleanPath string) string {
	if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Resource {
		return requestObjectHref(ctx, cleanPath)
	}
	return requestCollectionHref(cleanPath)
}

// setCollectionContentLocation names, in Content-Location, the trailing-slash
// form of a collection the Request-URI reached without one, as RFC 4918 §5.2
// asks of a server that serves such a request as the collection.
func setCollectionContentLocation(w http.ResponseWriter, r *http.Request) {
	if r == nil || r.URL == nil || strings.HasSuffix(r.URL.Path, "/") {
		return
	}
	cleanPath := cleanDAVPath(r.URL.Path)
	target := parseDAVTarget(cleanPath)
	collection := (target.Valid && !target.Resource) || cleanPath == "/dav" || strings.HasPrefix(cleanPath, "/dav/principals")
	if collection {
		w.Header().Set("Content-Location", requestCollectionHref(cleanPath))
	}
}

// createdMemberLocation is the Location a 201 creating the member at the
// decoded path carries: the href the member is listed by, under the request's
// spelling of its collection. The bool is false when that href is the path
// itself, which a 201 then identifies without a Location (RFC 9110 §15.3.2).
func createdMemberLocation(decodedPath string) (string, bool) {
	cleanPath := cleanDAVPath(decodedPath)
	target := parseDAVTarget(cleanPath)
	if !target.Valid || !target.Resource {
		return escapeDAVPath(cleanPath), false
	}
	href := objectHref(requestCollectionHref(cleanPath), target.ResourceName, memberExtension(target.Domain))
	return href, href != escapeDAVPath(cleanPath)
}

// calendarObjectConflictHref is the URL of the calendar object resource already
// holding a UID, as the CALDAV:no-uid-conflict error body reports it. RFC 4791
// §5.3.2.1 asks for that URL and the element's DTD requires it, so it is named
// even to a requester that may not read the resource. That is deliberate: the
// requester already knows the UID and may add or rewrite a member of the
// collection, so it learns one href in a collection it can write to.
func calendarObjectConflictHref(calendarID int64, event *store.Event) string {
	if event == nil {
		return ""
	}
	return calendarObjectHref(fmt.Sprintf("/dav/calendars/%d", calendarID), eventResourceName(*event))
}

// addressObjectConflictHref is its CardDAV:no-uid-conflict counterpart, which
// RFC 6352 §6.3.2.1 asks for in the same way.
func addressObjectConflictHref(addressBookID int64, resourceName string) string {
	return addressObjectHref(fmt.Sprintf("/dav/addressbooks/%d", addressBookID), resourceName)
}
