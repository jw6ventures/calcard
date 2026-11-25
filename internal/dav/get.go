package dav

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"path"
	"strings"
	"time"

	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) get(w http.ResponseWriter, r *http.Request) {
	h.logger().Trace("Get", "handling GET %s", r.URL.Path)
	cleanPath := path.Clean(r.URL.Path)
	if !strings.HasPrefix(cleanPath, "/dav") {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if strings.HasPrefix(cleanPath, "/dav/addressbooks/") {
		trimmed := strings.Trim(strings.TrimPrefix(cleanPath, "/dav/addressbooks"), "/")
		if trimmed != "" && len(strings.Split(trimmed, "/")) > 2 {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
	}

	user, ok := auth.UserFromContext(r.Context())
	if !ok {
		http.Error(w, "missing user", http.StatusUnauthorized)
		return
	}

	if calendarID, uid, matched, err := h.parseCalendarResourcePath(r.Context(), user, cleanPath); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, errAmbiguousCalendar) {
			http.Error(w, "ambiguous calendar path", http.StatusConflict)
			return
		}
		writeServerFailure(w, err, "failed to load calendar")
		return
	} else if matched {
		if calendarID == birthdayCalendarID {
			event, err := h.birthdayEvent(r.Context(), user, uid)
			if err != nil {
				if errors.Is(err, errTooManyCandidateRows) {
					writeInsufficientStorage(w)
					return
				}
				writeServerFailure(w, err, "failed to load birthday events")
				return
			}
			h.writeCalendarObject(w, r, event)
			return
		}

		if _, err := h.loadCalendarForObjectRead(r.Context(), user, calendarID, uid, cleanPath); err != nil {
			if errors.Is(err, store.ErrNotFound) || errors.Is(err, errForbidden) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			writeServerFailure(w, err, "failed to load calendar")
			return
		}
		event, err := h.store.Events.GetByResourceName(r.Context(), calendarID, uid)
		if err != nil {
			h.logger().Error("Get", "failed to load event %q from calendar %d: %v", uid, calendarID, err)
			writeServerFailure(w, err, "failed to load event")
			return
		}
		h.writeCalendarObject(w, r, event)
		return
	}

	if addressBookID, resourceName, matched, err := h.parseAddressBookResourcePath(r.Context(), user, cleanPath); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
		if errors.Is(err, errAmbiguousAddressBook) {
			http.Error(w, "ambiguous address book path", http.StatusConflict)
			return
		}
		writeServerFailure(w, err, "failed to load address book")
		return
	} else if matched {
		if _, err := h.loadAddressBookWithPrivilege(r.Context(), user, addressBookID, cleanPath, "read"); err != nil {
			if errors.Is(err, store.ErrNotFound) {
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			if errors.Is(err, errForbidden) {
				// Non-disclosure: an unreadable resource looks like a missing one
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			writeServerFailure(w, err, "failed to load address book")
			return
		}
		h.writeAddressBookContact(w, r, addressBookID, resourceName)
		return
	}

	if target := parsedDAVTarget(r.Context(), cleanPath); target.Valid && target.CollectionSegment != "" {
		h.refuseCollectionGet(w, r, user, cleanPath)
		return
	}
	http.Error(w, "not found", http.StatusNotFound)
}

// birthdayEvent is the generated birthday event whose UID is uid, or nil.
func (h *DavServer) birthdayEvent(ctx context.Context, user *store.User, uid string) (*store.Event, error) {
	if user == nil {
		return nil, nil
	}
	events, err := h.generateBirthdayEvents(ctx, user.ID)
	if err != nil {
		return nil, err
	}
	for i := range events {
		if events[i].UID == uid {
			return &events[i], nil
		}
	}
	return nil, nil
}

// writeCalendarObject answers a GET or HEAD of a calendar object resource
// whose stored state is event, nil for one that is not there.
func (h *DavServer) writeCalendarObject(w http.ResponseWriter, r *http.Request, event *store.Event) {
	if event == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if !h.requirePreconditions(w, r, eventValidators(event)) {
		return
	}
	w.Header().Set("Content-Type", "text/calendar")
	writeRepresentationValidators(w, event.ETag, event.LastModified)
	_, _ = w.Write([]byte(event.RawICAL))
}

// writeAddressBookContact answers a GET or HEAD of an address object resource,
// in the vCard version the Accept header negotiates (RFC 6352 §5.1.1).
//
// The version is content negotiation, so every answer carries Vary: Accept
// (RFC 9110 §12.5.5), and a converted card is a different representation from
// the stored one. RFC 9110 §8.8.3 has entity tags distinguish the
// representations of one resource, so a converted card is not tagged with the
// stored card's ETag: it gets convertedVCardETag, a strong tag of its own
// octets, and its If-None-Match and If-Match are evaluated against that tag. A
// client that cached the 3.0 card and now asks for 4.0 is sent the 4.0 card,
// not a 304 for the 3.0 one, and GET and HEAD agree because both convert. The
// stored card, served whenever the client asks for no other version, keeps
// exactly the stored ETag, the one PROPFIND's DAV:getetag reports and a PUT,
// DELETE, COPY or MOVE is conditioned on.
//
// Those methods act on the stored resource, so their If-Match is evaluated
// against the stored ETag only (RFC 9110 §13.1.1): a client that PUTs with
// If-Match carrying the tag of a converted card it fetched gets 412
// Precondition Failed, as that tag never names the stored state the PUT would
// replace. It must learn the stored tag -- DAV:getetag, or a GET whose Accept
// does not ask for conversion -- before writing conditionally.
func (h *DavServer) writeAddressBookContact(w http.ResponseWriter, r *http.Request, addressBookID int64, resourceName string) {
	contact, err := h.store.Contacts.GetByResourceName(r.Context(), addressBookID, resourceName)
	if err != nil {
		h.logger().Error("writeAddressBookContact", "failed to load contact %q from address book %d: %v", resourceName, addressBookID, err)
		writeServerFailure(w, err, "failed to load contact")
		return
	}
	if contact == nil {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Add("Vary", "Accept")
	data, converted, err := vcardDataForAccept(r.Context(), contact.RawVCard, r.Header.Get("Accept"))
	switch {
	case errors.Is(err, errVCardConversionRefused):
		writeCardDAVPrecondition(w, http.StatusNotAcceptable, "supported-address-data-conversion")
		return
	case errors.Is(err, context.Canceled):
		h.logger().Debug("writeAddressBookContact", "conversion of %q abandoned by the client: %v", r.URL.Path, err)
		w.WriteHeader(statusClientClosedRequest)
		return
	case err != nil:
		h.logger().Error("writeAddressBookContact", "failed to convert %q: %v", r.URL.Path, err)
		writeStatusText(w, http.StatusServiceUnavailable)
		return
	}
	validators := contactValidators(contact)
	if converted {
		validators.ETag = convertedVCardETag(data)
	}
	if !h.requirePreconditions(w, r, validators) {
		return
	}
	w.Header().Set("Content-Type", "text/vcard")
	writeRepresentationValidators(w, validators.ETag, contact.LastModified)
	_, _ = w.Write([]byte(data))
}

// convertedVCardETag is the strong entity tag of a card converted from the
// stored one: a digest of the octets served, so it changes whenever they do,
// whether because the stored card changed or the conversion did, and it never
// equals the stored card's tag, which digests other octets.
func convertedVCardETag(data string) string {
	return fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
}

func writeRepresentationValidators(w http.ResponseWriter, etag string, lastModified time.Time) {
	w.Header().Set("ETag", fmt.Sprintf("\"%s\"", etag))
	if !lastModified.IsZero() {
		w.Header().Set("Last-Modified", lastModified.UTC().Format(http.TimeFormat))
	}
}

// refuseCollectionGet answers a GET or HEAD of a calendar or address book
// collection. RFC 4918 §9.4 leaves GET on a collection to the server, and
// CalCard gives a collection no representation, so an existing one the
// requester may read answers 405 with the methods it does allow, and any other
// answers 404 as a missing one would.
func (h *DavServer) refuseCollectionGet(w http.ResponseWriter, r *http.Request, user *store.User, cleanPath string) {
	collection, err := h.readableValidators(r.Context(), user, cleanPath)
	if err != nil {
		writeServerFailure(w, err, "failed to load collection")
		return
	}
	if !collection.Exists {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Allow", collectionAllowHeader(h.allowHeaderForPath(cleanPath)))
	http.Error(w, "a collection has no representation to GET", http.StatusMethodNotAllowed)
}

// collectionAllowHeader is allow, an Allow header value, without GET and HEAD.
func collectionAllowHeader(allow string) string {
	methods := strings.Split(allow, ", ")
	kept := methods[:0]
	for _, method := range methods {
		if method != http.MethodGet && method != http.MethodHead {
			kept = append(kept, method)
		}
	}
	return strings.Join(kept, ", ")
}
