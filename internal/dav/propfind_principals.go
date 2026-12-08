package dav

import (
	"fmt"
	"strconv"
	"strings"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func (h *DavServer) principalResponses(cleanPath, depth string, user *store.User) ([]response, error) {
	relPath := strings.Trim(strings.TrimPrefix(cleanPath, principalPrefix), "/")
	principalHref := ensureCollectionHref(aclutil.PrincipalHref(user.ID))

	// Only the authenticated user's principal is exposed.
	if relPath == "" {
		collection := collectionResponse(ensureCollectionHref(principalPrefix), "Principals")
		collection.Propstat[0].Prop.SupportedReportSet = &supportedReportSet{Reports: aclPrincipalCollectionSupportedReports()}
		res := []response{collection}
		if depthIncludesChildren(depth) {
			res = append(res, principalResponse(principalHref, user))
		}
		return res, nil
	}

	if relPath != strconv.FormatInt(user.ID, 10) && relPath != strconv.FormatInt(user.ID, 10)+"/" {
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
		CalendarHomeSet:         &hrefListProp{Href: []string{calendarPrefix + "/"}},
		AddressbookHomeSet:      &hrefListProp{Href: []string{addressBookPrefix + "/"}},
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
