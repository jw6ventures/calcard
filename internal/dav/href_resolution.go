package dav

import (
	"context"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"
)

// isLocalOrigin reports whether an absolute URI or network-path reference with
// this scheme and authority names this server. Every URI reference a client
// sends to name a resource here -- a Destination, a DAV:href in a request body,
// an ACE principal -- is judged by it.
//
// Two authorities are local: the Host the request reached, and the one the
// configured base URL publishes. A reverse proxy commonly rewrites Host to the
// name it reaches CalCard by, while the client goes on writing the public name
// into the URIs it sends; the base URL is how this server knows that name.
//
// The scheme is not compared. Without TLS or a trusted X-Forwarded-Proto the
// server cannot tell which scheme the client used, and no property of this
// server depends on it, so the scheme serves only to supply a missing port. For
// the same reason a Host that names no port stands for either default port.
func (h *DavServer) isLocalOrigin(r *http.Request, scheme, rawAuthority string) bool {
	port := ""
	switch strings.ToLower(scheme) {
	case "":
	case "http":
		port = "80"
	case "https":
		port = "443"
	default:
		return false
	}
	candidate, ok := parseAuthority(rawAuthority)
	if !ok {
		return false
	}
	if candidate.port == "" {
		candidate.port = port
	}
	if requested, ok := parseAuthority(r.Host); ok && candidate.matches(requested) {
		return true
	}
	published, ok := h.publishedAuthority()
	return ok && candidate.matches(published)
}

// authority is a host and port in the normal form RFC 3986 §6.2.2 and §6.2.3
// give them, so that equal authorities compare equal however they were
// spelled. An empty port is one the URI left to its scheme's default.
type authority struct {
	host string
	port string
}

// matches compares two authorities, reading an empty port on either side as
// whichever of the two default ports the other names.
func (a authority) matches(b authority) bool {
	if a.host != b.host {
		return false
	}
	switch {
	case a.port == b.port:
		return true
	case a.port == "":
		return b.port == "80" || b.port == "443"
	case b.port == "":
		return a.port == "80" || a.port == "443"
	}
	return false
}

// parseAuthority normalizes a URI authority or Host header: the host is
// lower-cased and loses one trailing dot, an IP literal takes its canonical
// spelling without a zone, and the port loses its leading zeros. An authority
// carrying userinfo, naming no host, or with a port that is not a number names
// no server.
func parseAuthority(raw string) (authority, bool) {
	if raw == "" || strings.Contains(raw, "@") {
		return authority{}, false
	}
	host, port := raw, ""
	if colon := strings.LastIndexByte(raw, ':'); colon >= 0 && !strings.Contains(raw[colon:], "]") {
		host, port = raw[:colon], raw[colon+1:]
	}
	if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		addr, err := netip.ParseAddr(host[1 : len(host)-1])
		if err != nil || !addr.Is6() {
			return authority{}, false
		}
		host = addr.WithZone("").String()
	} else {
		if strings.ContainsAny(host, ":[]") {
			return authority{}, false
		}
		host = strings.ToLower(strings.TrimSuffix(host, "."))
	}
	if host == "" {
		return authority{}, false
	}
	if port != "" {
		number, err := strconv.ParseUint(port, 10, 16)
		if err != nil {
			return authority{}, false
		}
		port = strconv.FormatUint(number, 10)
	}
	return authority{host: host, port: port}, true
}

// publishedAuthority is the authority of the configured base URL, with its
// scheme's default port filled in. It is parsed once per server.
func (h *DavServer) publishedAuthority() (authority, bool) {
	if h.cfg == nil {
		return authority{}, false
	}
	h.publishedOnce.Do(func() {
		base, err := url.Parse(h.cfg.BaseURL)
		if err != nil || base.User != nil {
			return
		}
		published, ok := parseAuthority(base.Host)
		if !ok {
			return
		}
		if published.port == "" {
			switch strings.ToLower(base.Scheme) {
			case "http":
				published.port = "80"
			case "https":
				published.port = "443"
			default:
				return
			}
		}
		h.published, h.publishedOK = published, true
	})
	return h.published, h.publishedOK
}

// trimHrefFraming removes the indentation an XML serializer can put around
// element content, so a client that pretty-prints its request body still names
// the URI it wrote.
//
// Deliberately narrower than strings.TrimSpace, which strips every Unicode
// space -- U+00A0, U+2028, U+3000 and the rest. A URI is US-ASCII (RFC 3986
// §2), so none of those can be framing this server added; they are part of what
// the client sent, and discarding them would silently resolve an href to a
// resource the client did not name. Left in place, they simply fail to name any
// resource, which is the honest answer to a malformed href.
func trimHrefFraming(raw string) string {
	return strings.Trim(raw, xmlWhitespace)
}

// resolveDAVHrefReference resolves a DAV:href from a request body against
// basePath, or against the Request-URI when basePath is empty. An href naming
// another server, or a query other than the Request-URI's, names nothing here.
func (h *DavServer) resolveDAVHrefReference(rawHref, basePath string, r *http.Request) (*url.URL, bool) {
	resolved, ok := h.resolveLocalReference(rawHref, basePath, r)
	if !ok || resolved.RawQuery != r.URL.RawQuery || resolved.ForceQuery != r.URL.ForceQuery {
		return nil, false
	}
	return resolved, true
}

// resolveLocalReference resolves a URI reference a client sent to name a
// resource here (RFC 4918 §8.3), against basePath or, when that is empty, the
// Request-URI. It refuses userinfo, a fragment, and an authority naming another
// server, and leaves the query to the caller. Only the path and query of the
// result are meaningful: a relative reference keeps no scheme or authority.
func (h *DavServer) resolveLocalReference(rawRef, basePath string, r *http.Request) (*url.URL, bool) {
	rawRef = trimHrefFraming(rawRef)
	if r == nil || r.URL == nil || rawRef == "" {
		return nil, false
	}
	reference, err := url.Parse(rawRef)
	if err != nil || reference.User != nil || reference.Fragment != "" {
		return nil, false
	}
	if (reference.Scheme != "" || reference.Host != "") && !h.isLocalOrigin(r, reference.Scheme, reference.Host) {
		return nil, false
	}
	baseURI := url.URL{Path: r.URL.Path, RawPath: r.URL.RawPath, RawQuery: r.URL.RawQuery, ForceQuery: r.URL.ForceQuery}
	if basePath != "" {
		base, parseErr := url.Parse(basePath)
		if parseErr != nil || base.Scheme != "" || base.Host != "" || base.User != nil || base.Fragment != "" {
			return nil, false
		}
		baseURI.Path = base.Path
		baseURI.RawPath = base.RawPath
	}
	return baseURI.ResolveReference(reference), true
}

// davHrefReferenceBase is the base a DAV:href in a request body resolves
// against. RFC 3986 §5.2.2 discards the last segment of a base that does not end
// in "/", so a collection Request-URI written without its trailing slash needs
// the slash restored or a relative href would resolve above the collection
// holding the resource it names. A Request-URI naming an object resource wants
// that same discard and is left alone. requestPath is decoded; the base is
// returned percent-encoded, as url.Parse expects it.
func davHrefReferenceBase(ctx context.Context, requestPath string) string {
	cleanPath := cleanDAVPath(requestPath)
	if target := parsedDAVTarget(ctx, cleanPath); target.Valid && target.Resource {
		return requestObjectHref(ctx, cleanPath)
	}
	return ensureCollectionHref(escapeDAVPath(cleanPath))
}

// resolvedObjectHref is one DAV:href from a request body resolved against the
// Request-URI. Path is the percent-encoded path it names and is set whenever
// the href resolved at all, including when it names no object resource, so a
// response can still carry the best href the request gave for it.
type resolvedObjectHref struct {
	Path          string
	Segment       string
	MemberSegment string
	ResourceName  string
}

// resolveCalendarHrefForRequest and resolveAddressBookHrefForRequest resolve one
// DAV:href from a multiget body against the Request-URI and split the result
// into its collection segment and resource name. The bool reports whether the
// href names an object resource in that domain, not whether it resolved.
func (h *DavServer) resolveCalendarHrefForRequest(rawHref string, r *http.Request) (resolvedObjectHref, bool) {
	return h.resolveObjectHrefForRequest(rawHref, calendarPrefix, r)
}

func (h *DavServer) resolveAddressBookHrefForRequest(rawHref string, r *http.Request) (resolvedObjectHref, bool) {
	return h.resolveObjectHrefForRequest(rawHref, addressBookPrefix, r)
}

func (h *DavServer) resolveObjectHrefForRequest(rawHref, prefix string, r *http.Request) (resolvedObjectHref, bool) {
	if r == nil || r.URL == nil {
		return resolvedObjectHref{}, false
	}
	resolved, ok := h.resolveDAVHrefReference(rawHref, davHrefReferenceBase(r.Context(), r.URL.Path), r)
	if !ok {
		return resolvedObjectHref{}, false
	}
	escapedPath := resolved.EscapedPath()
	cleanPath := path.Clean(escapedPath)
	segment, memberSegment, ok := parseEscapedResourcePath(cleanPath, prefix)
	if ok && strings.HasSuffix(escapedPath, "/") {
		// RFC 3986 makes x.ics/ another URI than x.ics, and one no object
		// resource has.
		return resolvedObjectHref{Path: cleanPath + "/"}, false
	}
	resourceName := memberNameFromSegment(memberSegment, domainForPrefix(prefix))
	return resolvedObjectHref{Path: cleanPath, Segment: segment, MemberSegment: memberSegment, ResourceName: resourceName}, ok
}

// parseEscapedResourcePath splits an already-cleaned object-resource path that
// is still percent-encoded, which is the form a resolved DAV:href arrives in,
// into its decoded collection and member segments. A member segment may hold
// a slash written %2F; a collection segment may not.
func parseEscapedResourcePath(cleanPath, prefix string) (string, string, bool) {
	collectionPrefix := prefix + "/"
	if !strings.HasPrefix(cleanPath, collectionPrefix) {
		return "", "", false
	}
	parts := strings.Split(strings.TrimPrefix(cleanPath, collectionPrefix), "/")
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return "", "", false
	}
	segment, err := url.PathUnescape(parts[0])
	if err != nil {
		return "", "", false
	}
	memberSegment, err := url.PathUnescape(parts[1])
	if err != nil || segment == "" || strings.Contains(segment, "/") {
		return "", "", false
	}
	if name := memberNameFromSegment(memberSegment, domainForPrefix(prefix)); name == "" || !addressableMemberName(name) {
		return "", "", false
	}
	return segment, memberSegment, true
}
