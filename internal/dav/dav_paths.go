package dav

import (
	"net/url"
	"path"
	"strconv"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

// Collection URL prefixes for the default DAV modules. Used by the shared
// path/ACL helpers below so calendar and address-book code stays in lockstep.
const (
	davRootPath       = "/dav"
	principalPrefix   = "/dav/principals"
	calendarPrefix    = "/dav/calendars"
	addressBookPrefix = "/dav/addressbooks"
)

// isDAVRootPath reports whether cleanPath is the service root or one of the three collection roots.
func isDAVRootPath(cleanPath string) bool {
	return cleanPath == davRootPath || cleanPath == principalPrefix || cleanPath == calendarPrefix || cleanPath == addressBookPrefix
}

// collectionPathForPrefix reduces a resource path to its owning collection path
// (e.g. "/dav/calendars/12/foo.ics" -> "/dav/calendars/12"). Paths outside the
// prefix are returned normalized but otherwise unchanged.
func collectionPathForPrefix(cleanPath, prefix string) string {
	cleanPath = cleanDAVPath(cleanPath)
	if !strings.HasPrefix(cleanPath, prefix+"/") {
		return cleanPath
	}
	trimmed := strings.TrimPrefix(cleanPath, prefix+"/")
	parts := strings.Split(trimmed, "/")
	if len(parts) == 0 || strings.TrimSpace(parts[0]) == "" {
		return prefix
	}
	return path.Join(prefix, parts[0])
}

// collectionResourcePath builds the canonical path of a collection by ID.
func collectionResourcePath(prefix string, id int64) string {
	return path.Join(prefix, strconv.FormatInt(id, 10))
}

func calendarCollectionPath(cleanPath string) string {
	return collectionPathForPrefix(cleanPath, calendarPrefix)
}

// calendarCollectionResourcePath is the canonical DAV path a calendar
// collection's lock, ACL and dead-property state is keyed by.
func calendarCollectionResourcePath(calendarID int64) string {
	return collectionResourcePath(calendarPrefix, calendarID)
}

func addressBookCollectionPath(cleanPath string) string {
	return collectionPathForPrefix(cleanPath, addressBookPrefix)
}

func addressBookCollectionResourcePath(bookID int64) string {
	return collectionResourcePath(addressBookPrefix, bookID)
}

// requestPathForCanonical is the decoded path a request names the resource at
// canonicalPath by, so that canonicalizing it gives canonicalPath back: an
// object's path with its extension, and any other path unchanged. An object is
// any member of a calendar or address book, a name such as ".hidden" with no
// stem before its dot included.
func requestPathForCanonical(canonicalPath string) string {
	for _, candidate := range []struct{ prefix, ext string }{{calendarPrefix, ".ics"}, {addressBookPrefix, ".vcf"}} {
		rest, ok := strings.CutPrefix(canonicalPath, candidate.prefix+"/")
		if !ok {
			continue
		}
		if collection, name, member := strings.Cut(rest, "/"); member && collection != "" && name != "" && !strings.Contains(name, "/") {
			return canonicalPath + candidate.ext
		}
	}
	return canonicalPath
}

// objectStatePath is the path the member resourceName of the canonical
// collectionPath keeps its ACL entries, locks and dead properties at, which
// is also its canonical path.
func objectStatePath(collectionPath, resourceName string) string {
	return store.MemberStatePath(collectionPath, resourceName)
}

// normalizeDAVHref turns a percent-encoded href into the decoded, cleaned path
// it names. It must not be given a path that is already decoded: a resource
// name containing "%" would be decoded a second time.
func normalizeDAVHref(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return ""
	}
	if u, err := url.Parse(trimmed); err == nil {
		if u.Path != "" {
			trimmed = u.Path
		}
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." {
		cleaned = "/"
	}
	if !strings.HasPrefix(cleaned, "/") {
		cleaned = "/" + strings.TrimPrefix(cleaned, "/")
	}
	return cleaned
}

// cleanDAVPath cleans an already-decoded path without decoding it again.
func cleanDAVPath(decoded string) string {
	if strings.TrimSpace(decoded) == "" {
		return ""
	}
	cleaned := path.Clean(decoded)
	if cleaned == "." {
		cleaned = "/"
	}
	if !strings.HasPrefix(cleaned, "/") {
		cleaned = "/" + cleaned
	}
	return cleaned
}

// escapeDAVPath percent-encodes each segment of a decoded path, as hrefs for
// object resources are written.
func escapeDAVPath(decoded string) string {
	segments := strings.Split(decoded, "/")
	for i := range segments {
		segments[i] = url.PathEscape(segments[i])
	}
	return strings.Join(segments, "/")
}
