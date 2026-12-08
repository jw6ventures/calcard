package dav

import (
	"fmt"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) principalURL(user *store.User) string {
	return fmt.Sprintf("/dav/principals/%d/", user.ID)
}

func (h *DavServer) principalResponses(cleanPath, depth string, user *store.User) ([]response, error) {
	relPath := strings.Trim(strings.TrimPrefix(cleanPath, "/dav/principals"), "/")
	principalHref := ensureCollectionHref(h.principalURL(user))

	// Only the authenticated user's principal is exposed.
	if relPath == "" {
		collection := collectionResponse(ensureCollectionHref("/dav/principals"), "Principals")
		collection.Propstat[0].Prop.SupportedReportSet = &supportedReportSet{Reports: aclPrincipalCollectionSupportedReports()}
		res := []response{collection}
		if depthIncludesChildren(depth) {
			res = append(res, principalResponse(principalHref, user))
		}
		return res, nil
	}

	if relPath != fmt.Sprint(user.ID) && relPath != fmt.Sprint(user.ID)+"/" {
		return nil, store.ErrNotFound
	}

	return []response{principalResponse(principalHref, user)}, nil
}

// principalDisplayName returns a guaranteed non-empty display name for a
// principal. RFC 3744 §4 requires DAV:displayname on a principal to be a
// non-empty human-readable name, so fall back to the principal identifier when
// the user has neither a full name nor a login email.
func principalDisplayName(user *store.User) string {
	if name := strings.TrimSpace(user.DisplayName()); name != "" {
		return name
	}
	return fmt.Sprintf("Principal %d", user.ID)
}

func principalResponse(href string, user *store.User) response {
	p := prop{
		DisplayName:             stringPtr(principalDisplayName(user)),
		ResourceType:            &resourceType{Principal: &struct{}{}},
		PrincipalURL:            &hrefProp{Href: href},
		CurrentUserPrincipal:    &hrefProp{Href: href},
		CurrentUserPrincipalURL: &hrefProp{Href: href},
		CalendarHomeSet:         &hrefListProp{Href: []string{"/dav/calendars/"}},
		AddressbookHomeSet:      &hrefListProp{Href: []string{"/dav/addressbooks/"}},
		SupportedReportSet:      &supportedReportSet{Reports: aclResourceSupportedReports()},
	}
	return response{Href: href, Propstat: []propstat{{Prop: p, Status: httpStatusOK}}}
}

func rootCollectionResponse(href string, principalHref string) response {
	p := prop{
		DisplayName:             stringPtr("CalCard DAV"),
		ResourceType:            &resourceType{Collection: &struct{}{}},
		CurrentUserPrincipal:    &hrefProp{Href: principalHref},
		CurrentUserPrincipalURL: &hrefProp{Href: principalHref},
		SupportedReportSet:      combinedSupportedReports(),
	}
	return response{Href: href, Propstat: []propstat{{Prop: p, Status: httpStatusOK}}}
}
