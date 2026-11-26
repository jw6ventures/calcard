package dav

import (
	"context"
	"errors"
	"net/http"
	"net/netip"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

type davPathDomain uint8

const (
	davPathUnknown davPathDomain = iota
	davPathCalendar
	davPathAddressBook
)

type davTarget struct {
	CleanPath         string
	Domain            davPathDomain
	CollectionSegment string
	// MemberSegment is the decoded last segment naming the member, and
	// ResourceName the stored name it resolves to.
	MemberSegment string
	ResourceName  string
	Resource      bool
	Valid         bool
}

// parseDAVTarget and parsedDAVTarget take a decoded path, such as
// r.URL.Path; a DAV:href from a body goes through normalizeDAVHref first.
func parseDAVTarget(rawPath string) davTarget {
	cleanPath := cleanDAVPath(rawPath)
	domain, rest, ok := splitDAVDomain(cleanPath)
	if !ok {
		return davTarget{CleanPath: cleanPath}
	}
	return buildDAVTarget(cleanPath, domain, rest, strings.Split(rest, "/"))
}

// parseRequestDAVTarget parses the Request-URI from its percent-encoded path,
// split only at the slashes it carries literally. A member segment written
// with %2F therefore names the one member whose name holds a slash, as the
// hrefs this server reports for such a member spell it (RFC 3986 §2.2).
// CleanPath stays the decoded path the handlers resolve the request by.
func parseRequestDAVTarget(r *http.Request) davTarget {
	cleanPath := cleanDAVPath(r.URL.Path)
	domain, rest, ok := splitDAVDomain(cleanDAVPath(r.URL.EscapedPath()))
	if !ok {
		return parseDAVTarget(cleanPath)
	}
	escaped := strings.Split(rest, "/")
	parts := make([]string, len(escaped))
	for i, segment := range escaped {
		decoded, err := url.PathUnescape(segment)
		if err != nil {
			return davTarget{CleanPath: cleanPath, Domain: domain}
		}
		parts[i] = decoded
	}
	return buildDAVTarget(cleanPath, domain, rest, parts)
}

// splitDAVDomain finds the collection home a clean path lies in and returns
// the rest of the path below it.
func splitDAVDomain(cleanPath string) (davPathDomain, string, bool) {
	for _, domain := range []davPathDomain{davPathCalendar, davPathAddressBook} {
		prefix := prefixForDomain(domain)
		if cleanPath == prefix {
			return domain, "", true
		}
		if rest, ok := strings.CutPrefix(cleanPath, prefix+"/"); ok {
			return domain, rest, true
		}
	}
	return davPathUnknown, "", false
}

func buildDAVTarget(cleanPath string, domain davPathDomain, rest string, parts []string) davTarget {
	target := davTarget{CleanPath: cleanPath, Domain: domain}
	if rest == "" {
		target.Valid = true
		return target
	}
	if parts[0] == "" || strings.Contains(parts[0], "/") {
		return target
	}
	target.CollectionSegment = parts[0]
	if len(parts) == 1 {
		target.Valid = true
		return target
	}
	if len(parts) != 2 || parts[1] == "" {
		return target
	}
	target.MemberSegment = parts[1]
	target.ResourceName = memberNameFromSegment(parts[1], domain)
	if target.ResourceName == "" {
		return target
	}
	target.Resource = true
	target.Valid = true
	return target
}

// legacyMemberName is the name a release that stripped every extension stored
// a member written at segment under: the segment without its last extension.
func legacyMemberName(segment string) string {
	return strings.TrimSuffix(segment, path.Ext(segment))
}

// memberExtension is the extension a member's href carries in the collections
// of domain.
func memberExtension(domain davPathDomain) string {
	switch domain {
	case davPathCalendar:
		return ".ics"
	case davPathAddressBook:
		return ".vcf"
	}
	return ""
}

// memberNameFromSegment is the stored name of the member the decoded last path
// segment names. A member's href is its stored name followed by its
// collection's extension (objectHref), so the segment loses that extension,
// matched in any case, and nothing else: x.ics, x.ICS and x name one member,
// while x.txt and uid@host.example.com are names of their own.
func memberNameFromSegment(segment string, domain davPathDomain) string {
	extension := memberExtension(domain)
	if extension == "" || len(segment) < len(extension) {
		return segment
	}
	stem, suffix := segment[:len(segment)-len(extension)], segment[len(segment)-len(extension):]
	if strings.EqualFold(suffix, extension) {
		return stem
	}
	return segment
}

// addressableMemberName reports whether a stored member name has a path of
// its own: that the decoded href naming it, and the state path its ACL
// entries, locks and dead properties are kept at (MemberStatePath), survive
// path cleaning unaltered. A name holding no slash is one segment and does;
// ValidMemberName and refusedMemberName rule on "." and "..". A name holding a
// slash, which only a release before store.ValidMemberName could store, does
// only when every part between its slashes is a segment other than "", "."
// and "..": team/alice does, while team/../event is event once cleaned and
// team//alice is team/alice. Such a member would be authorized at the path
// of the other resource its own cleans to, so it is served at no URL and
// listed nowhere; the row must be renamed to be reached again.
func addressableMemberName(name string) bool {
	if !strings.Contains(name, "/") {
		return true
	}
	for part := range strings.SplitSeq(name, "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}

func parsedDAVTarget(ctx context.Context, rawPath string) davTarget {
	cleanPath := cleanDAVPath(rawPath)
	if state := davRequestStateFromContext(ctx); state != nil {
		if target, ok := state.primaryDAVTarget(cleanPath); ok {
			return target
		}
	}
	return parseDAVTarget(cleanPath)
}

// memberNameCacheKey names one member segment of one collection.
type memberNameCacheKey struct {
	domain       davPathDomain
	collectionID int64
	segment      string
}

type memberNameCache struct {
	mu    sync.Mutex
	names map[memberNameCacheKey]string
}

type memberNameCacheContextKey struct{}

// withMemberNameCache gives a request one cache of the member names its
// segments resolved to, so each costs its lookups once.
func withMemberNameCache(ctx context.Context) context.Context {
	return context.WithValue(ctx, memberNameCacheContextKey{}, &memberNameCache{names: map[memberNameCacheKey]string{}})
}

// resolveMemberName is the stored name the decoded member segment of
// collection collectionID names. That is the segment without the collection's
// extension (memberNameFromSegment), unless no member has that name and one
// has the segment's legacyMemberName, the segment without its last extension:
// rows stored under that rule stay reached at the URLs their clients wrote.
// A stored name does not record which rule produced it, so any member whose
// name is a URL's legacyMemberName answers at that URL while no member has the
// URL's own name: meeting answers at meeting.2026.
func (h *DavServer) resolveMemberName(ctx context.Context, domain davPathDomain, collectionID int64, segment string) (string, error) {
	name := memberNameFromSegment(segment, domain)
	legacy := legacyMemberName(segment)
	if legacy == name || legacy == "" || collectionID == birthdayCalendarID || h == nil || h.store == nil {
		return name, nil
	}
	key := memberNameCacheKey{domain: domain, collectionID: collectionID, segment: segment}
	cache, _ := ctx.Value(memberNameCacheContextKey{}).(*memberNameCache)
	if cache != nil {
		cache.mu.Lock()
		cached, ok := cache.names[key]
		cache.mu.Unlock()
		if ok {
			return cached, nil
		}
	}
	resolved, err := h.chooseMemberName(ctx, domain, collectionID, name, legacy)
	if err != nil {
		return "", err
	}
	if cache != nil {
		cache.mu.Lock()
		cache.names[key] = resolved
		cache.mu.Unlock()
	}
	return resolved, nil
}

// chooseMemberName is the first of name and legacy that a member of
// collectionID is stored under, or name when neither is. Only whether each
// exists is read, in one metadata read without the members' bodies: a URL
// resolved for a getetag-only REPORT must not cost a body read.
func (h *DavServer) chooseMemberName(ctx context.Context, domain davPathDomain, collectionID int64, name, legacy string) (string, error) {
	// A legacy reading of the segment that has no path of its own is no
	// member the URL can name: a/..b never answers for the member a/.
	candidates := make([]string, 0, 2)
	for _, candidate := range []string{name, legacy} {
		if addressableMemberName(candidate) {
			candidates = append(candidates, candidate)
		}
	}
	if len(candidates) == 0 {
		return name, nil
	}
	stored := make(map[string]struct{}, len(candidates))
	switch {
	case domain == davPathCalendar && h.store.Events != nil:
		events, err := h.store.Events.ListMetadataByResourceNames(ctx, collectionID, candidates)
		if err != nil {
			return "", err
		}
		for i := range events {
			stored[eventResourceName(events[i])] = struct{}{}
		}
	case domain == davPathAddressBook && h.store.Contacts != nil:
		contacts, err := h.store.Contacts.ListMetadataByResourceNames(ctx, collectionID, candidates)
		if err != nil {
			return "", err
		}
		for i := range contacts {
			stored[contactResourceName(contacts[i])] = struct{}{}
		}
	}
	for _, candidate := range candidates {
		if _, ok := stored[candidate]; ok {
			return candidate, nil
		}
	}
	return name, nil
}

// invalidateRequestResolution drops what the request has read and resolved --
// the cached state invalidateDAVRequestState drops, and the member the
// Request-URI was resolved to -- and resolves the Request-URI again. A request
// retried because the state it was authorized against changed calls it, since
// the member its URL resolved to may be the change.
func (h *DavServer) invalidateRequestResolution(r *http.Request) error {
	invalidateDAVRequestState(r.Context())
	if cache, _ := r.Context().Value(memberNameCacheContextKey{}).(*memberNameCache); cache != nil {
		cache.mu.Lock()
		clear(cache.names)
		cache.mu.Unlock()
	}
	if state := davRequestStateFromContext(r.Context()); state != nil {
		if target, ok := state.primaryDAVTarget(cleanDAVPath(r.URL.Path)); ok && target.Resource {
			target.ResourceName = memberNameFromSegment(target.MemberSegment, target.Domain)
			state.setPrimaryDAVTarget(target)
		}
	}
	return h.resolvePrimaryMemberName(r)
}

// writeRetryResolutionFailure answers a retried request whose Request-URI no
// longer resolves: its collection went away or became ambiguous meanwhile.
func writeRetryResolutionFailure(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		http.Error(w, "collection not found", http.StatusNotFound)
	case errors.Is(err, errAmbiguousCalendar), errors.Is(err, errAmbiguousAddressBook):
		http.Error(w, "ambiguous collection path", http.StatusConflict)
	default:
		writeServerFailure(w, err, "failed to resolve resource")
	}
}

// resolvePrimaryMemberName settles the member the Request-URI names, so every
// handler reading the request's target (parsedDAVTarget) reads the member
// resolveMemberName chose.
func (h *DavServer) resolvePrimaryMemberName(r *http.Request) error {
	state := davRequestStateFromContext(r.Context())
	user, ok := auth.UserFromContext(r.Context())
	if state == nil || !ok {
		return nil
	}
	target, ok := state.primaryDAVTarget(cleanDAVPath(r.URL.Path))
	if !ok || !target.Resource {
		return nil
	}
	resolve := h.resolveCalendarID
	if target.Domain == davPathAddressBook {
		resolve = h.resolveAddressBookID
	}
	collectionID, found, err := resolve(r.Context(), user, target.CollectionSegment)
	// A collection the segment names none or several of is left for the
	// handler to answer as it maps that lookup (404 or 409). A lookup that
	// failed is the server's: the member left unresolved would otherwise read
	// as its default name and turn the failure into a client answer.
	if err != nil && !collectionSegmentUnresolved(err) {
		return err
	}
	if err != nil || !found {
		return nil
	}
	name, err := h.resolveMemberName(r.Context(), target.Domain, collectionID, target.MemberSegment)
	if err != nil {
		return err
	}
	if name != target.ResourceName {
		target.ResourceName = name
		state.setPrimaryDAVTarget(target)
	}
	return nil
}

// collectionSegmentUnresolved reports whether err, from resolveCalendarID or
// resolveAddressBookID, says the segment names no single collection of the
// user's -- none, or more than one -- rather than that the lookup failed. The
// first is the client's answer (a 404 or 409, or a member 404 in a multiget);
// the second is the server's and is answered as a failure.
func collectionSegmentUnresolved(err error) bool {
	return errors.Is(err, store.ErrNotFound) || errors.Is(err, errAmbiguousCalendar) || errors.Is(err, errAmbiguousAddressBook)
}

func (h *DavServer) resolveAddressBookID(ctx context.Context, user *store.User, segment string) (int64, bool, error) {
	if segment == "" {
		return 0, false, nil
	}
	if id, err := strconv.ParseInt(segment, 10, 64); err == nil {
		return id, true, nil
	}
	if user == nil {
		return 0, false, store.ErrNotFound
	}
	key := collectionResolutionKey{userID: user.ID, prefix: addressBookPrefix, segment: segment}
	if state := davRequestStateFromContext(ctx); state != nil {
		if result, ok := state.collectionResolution(key); ok {
			return result.id, result.ok, result.err
		}
	}
	book, err := h.loadAddressBookByName(ctx, user, segment)
	result := collectionResolutionResult{}
	if err != nil {
		if errors.Is(err, errAmbiguousAddressBook) {
			result.err = errAmbiguousAddressBook
		} else if errors.Is(err, store.ErrNotFound) {
			result.err = store.ErrNotFound
		} else {
			return 0, false, err
		}
	} else {
		result.id = book.ID
		result.ok = true
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		state.putCollectionResolution(key, result)
	}
	return result.id, result.ok, result.err
}

func (h *DavServer) resolveCalendarID(ctx context.Context, user *store.User, segment string) (int64, bool, error) {
	if segment == "" {
		return 0, false, nil
	}
	if id, err := strconv.ParseInt(segment, 10, 64); err == nil {
		return id, true, nil
	}
	if h.store == nil || h.store.Calendars == nil {
		return 0, false, nil
	}
	userID := int64(0)
	if user != nil {
		userID = user.ID
	}
	key := collectionResolutionKey{userID: userID, prefix: calendarPrefix, segment: segment}
	if state := davRequestStateFromContext(ctx); state != nil {
		if result, ok := state.collectionResolution(key); ok {
			return result.id, result.ok, result.err
		}
	}
	cal, err := h.loadCalendarByName(ctx, user, segment)
	result := collectionResolutionResult{}
	if err != nil {
		if errors.Is(err, errAmbiguousCalendar) {
			result.err = errAmbiguousCalendar
		} else if errors.Is(err, store.ErrNotFound) {
			result.err = store.ErrNotFound
		} else {
			return 0, false, err
		}
	} else {
		result.id = cal.ID
		result.ok = true
	}
	if state := davRequestStateFromContext(ctx); state != nil {
		state.putCollectionResolution(key, result)
	}
	return result.id, result.ok, result.err
}

func (h *DavServer) parseCalendarResourcePath(ctx context.Context, user *store.User, rawPath string) (int64, string, bool, error) {
	target := parsedDAVTarget(ctx, rawPath)
	if !target.Valid || target.Domain != davPathCalendar || !target.Resource {
		return 0, "", false, nil
	}
	id, ok, err := h.resolveCalendarID(ctx, user, target.CollectionSegment)
	if err != nil {
		if errors.Is(err, errAmbiguousCalendar) {
			return 0, target.ResourceName, true, errAmbiguousCalendar
		}
		if errors.Is(err, store.ErrNotFound) {
			return 0, target.ResourceName, true, err
		}
		return 0, "", false, err
	}
	if !ok {
		return 0, target.ResourceName, true, store.ErrNotFound
	}
	name, err := h.resolveMemberName(ctx, davPathCalendar, id, target.MemberSegment)
	if err != nil {
		return 0, "", false, err
	}
	return id, name, true, nil
}

func parseAddressBookResourceSegments(rawPath string) (string, string, bool) {
	target := parseDAVTarget(rawPath)
	if !target.Valid || target.Domain != davPathAddressBook || !target.Resource {
		return "", "", false
	}
	return target.CollectionSegment, target.ResourceName, true
}

func (h *DavServer) parseAddressBookResourcePath(ctx context.Context, user *store.User, rawPath string) (int64, string, bool, error) {
	target := parsedDAVTarget(ctx, rawPath)
	if !target.Valid || target.Domain != davPathAddressBook || !target.Resource {
		return 0, "", false, nil
	}
	id, ok, err := h.resolveAddressBookID(ctx, user, target.CollectionSegment)
	if err != nil {
		if errors.Is(err, errAmbiguousAddressBook) {
			return 0, target.ResourceName, true, errAmbiguousAddressBook
		}
		if errors.Is(err, store.ErrNotFound) {
			return 0, target.ResourceName, true, err
		}
		return 0, "", false, err
	}
	if !ok {
		return 0, target.ResourceName, true, store.ErrNotFound
	}
	name, err := h.resolveMemberName(ctx, davPathAddressBook, id, target.MemberSegment)
	if err != nil {
		return 0, "", false, err
	}
	return id, name, true, nil
}

// parseResourcePath extracts the numeric collection ID and resource name from a
// percent-encoded DAV:href, absolute or not. The boolean reports whether the
// href matched the expected prefix and named both parts.
func parseResourcePath(href, prefix string) (int64, string, bool) {
	target := parseDAVTarget(normalizeDAVHref(href))
	if !target.Valid || !target.Resource || target.Domain != domainForPrefix(prefix) {
		return 0, "", false
	}
	id, err := strconv.ParseInt(target.CollectionSegment, 10, 64)
	if err != nil {
		return 0, "", false
	}
	return id, target.ResourceName, true
}

// domainForPrefix is the domain of the collections under prefix.
func domainForPrefix(prefix string) davPathDomain {
	switch prefix {
	case calendarPrefix:
		return davPathCalendar
	case addressBookPrefix:
		return davPathAddressBook
	}
	return davPathUnknown
}

// prefixForDomain is the path prefix the collections of domain live under.
func prefixForDomain(domain davPathDomain) string {
	switch domain {
	case davPathCalendar:
		return calendarPrefix
	case davPathAddressBook:
		return addressBookPrefix
	}
	return ""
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
	if h == nil || h.cfg == nil {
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

// xmlWhitespace is what XML 1.0 §2.3 defines whitespace to be. It is the exact
// set a serializer can introduce around element content, and therefore the
// exact set that can be stripped back off a DAV:href.
const xmlWhitespace = " \t\r\n"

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
func davHrefReferenceBase(requestPath string) string {
	cleanPath := cleanDAVPath(requestPath)
	base := escapeDAVPath(cleanPath)
	if target := parseDAVTarget(cleanPath); target.Valid && target.Resource {
		return base
	}
	return ensureCollectionHref(base)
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
	resolved, ok := h.resolveDAVHrefReference(rawHref, davHrefReferenceBase(r.URL.Path), r)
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

// unservableTargetStatus is the status a request is answered with when its
// Request-URI names a location in a calendar or address book home that no
// resource here can have, or 0 when it names one that can exist.
//
// The decoded path the handlers resolve cannot tell a %2F from a slash, which
// RFC 3986 §2.2 keeps distinct:
//   - %2F in a collection segment, or a path deeper than a member, would
//     reach another resource than the one named, so such a URI names
//     nothing; a request that would create one is refused.
//   - %2F in the member segment names a member stored under a name holding a
//     slash, which listings report so. It is served for reading only: the
//     handlers that change a member find its collection from the decoded path,
//     and new names holding a slash are refused anyway (store.ValidMemberName).
//     A name with an empty, "." or ".." part between its slashes has no path
//     of its own (addressableMemberName): its decoded path cleans to another
//     resource's, whose ACL every privilege check would read, so it names
//     nothing to any method.
//
// A trailing slash after an object resource's name is likewise another URI
// than the object's (RFC 3986 §6), and one no collection here can be created
// at, so it names nothing. MKCOL and MKCALENDAR answer their own
// preconditions for these, but not for an unaddressable member: its decoded
// path cleans to a sibling of the one named, whose preconditions are not the
// named location's, so it is not found to them as to every other method.
func unservableTargetStatus(r *http.Request) int {
	if r == nil || r.URL == nil {
		return 0
	}
	request := parseRequestDAVTarget(r)
	if request.Domain == davPathUnknown {
		return 0
	}
	if request.Resource && strings.Contains(request.MemberSegment, "/") && !addressableMemberName(request.ResourceName) {
		return http.StatusNotFound
	}
	if r.Method == "MKCOL" || r.Method == "MKCALENDAR" {
		return 0
	}
	switch {
	case request.Resource && strings.Contains(request.MemberSegment, "/"):
		switch r.Method {
		case http.MethodGet, http.MethodHead, "PROPFIND", "REPORT", http.MethodOptions:
			return 0
		}
		return http.StatusForbidden
	case !request.Valid && (request.CollectionSegment != "" || strings.Contains(strings.ToLower(r.URL.EscapedPath()), "%2f")):
		if r.Method == http.MethodPut || r.Method == "LOCK" {
			return http.StatusForbidden
		}
		return http.StatusNotFound
	case request.Resource && strings.HasSuffix(r.URL.Path, "/"):
		return http.StatusNotFound
	}
	return 0
}

// isValidCalendarSlug validates calendar slugs for path safety.
// Slugs must: start/end with alphanumeric, contain only [a-z0-9-], be 1-64 chars.
func isValidCalendarSlug(slug string) bool {
	if len(slug) == 0 || len(slug) > 64 {
		return false
	}
	if slug[0] == '-' || slug[len(slug)-1] == '-' {
		return false
	}
	for _, ch := range slug {
		if !((ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '-') {
			return false
		}
	}
	return true
}
