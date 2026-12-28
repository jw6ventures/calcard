package dav

import (
	"context"
	"fmt"
	"strconv"
	"strings"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// principalResponses answers the principal collection or a principal below it.
// The collection lists the requester alone, so that a shared server does not
// enumerate its users; another principal is answered at its own path to a
// requester who may read it, by the decision the principal reports list it by
// (aclPrincipalResponses), and otherwise as one that does not exist.
func (h *DavServer) principalResponses(ctx context.Context, cleanPath, depth string, user *store.User) ([]response, error) {
	relPath := strings.Trim(strings.TrimPrefix(cleanPath, principalPrefix), "/")
	principalHref := ensureCollectionHref(aclutil.PrincipalHref(user.ID))

	if relPath == "" {
		collection := collectionResponse(ensureCollectionHref(principalPrefix), "Principals")
		collection.Propstat[0].Prop.SupportedReportSet = principalCollectionSupportedReports()
		res := []response{collection}
		if depthIncludesChildren(depth) {
			res = append(res, principalResponse(principalHref, user, user))
		}
		return res, nil
	}

	id, ok := parsePrincipalPath(cleanDAVPath(cleanPath))
	if !ok || relPath != strconv.FormatInt(id, 10) {
		return nil, store.ErrNotFound
	}
	if id == user.ID {
		return []response{principalResponse(principalHref, user, user)}, nil
	}
	principals, err := h.aclPrincipalResponses(ctx, user, []string{aclutil.PrincipalHref(id)})
	if err != nil {
		return nil, err
	}
	if len(principals) != 1 || len(principals[0].Propstat) == 0 {
		return nil, store.ErrNotFound
	}
	return principals, nil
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

// principalResponse describes principal, at href, to the requester current,
// whose own principal DAV:current-user-principal names (RFC 5397 §3).
func principalResponse(href string, principal, current *store.User) response {
	currentHref := ensureCollectionHref(aclutil.PrincipalHref(current.ID))
	p := prop{
		DisplayName:             langStringPtr(principalDisplayName(principal), nil),
		ResourceType:            &resourceType{Principal: &struct{}{}},
		PrincipalURL:            &hrefProp{Href: href},
		CurrentUserPrincipal:    &hrefProp{Href: currentHref},
		CurrentUserPrincipalURL: &hrefProp{Href: currentHref},
		CalendarHomeSet:         &hrefListProp{Href: []string{calendarPrefix + "/"}},
		AddressbookHomeSet:      &hrefListProp{Href: []string{addressBookPrefix + "/"}},
		SupportedReportSet:      principalSupportedReports(),
	}
	return response{Href: href, Propstat: []propstat{{Prop: p, Status: httpStatusOK}}}
}

func rootCollectionResponse(href string, principalHref string) response {
	p := prop{
		DisplayName:             langStringPtr("CalCard DAV", nil),
		ResourceType:            &resourceType{Collection: &struct{}{}},
		CurrentUserPrincipal:    &hrefProp{Href: principalHref},
		CurrentUserPrincipalURL: &hrefProp{Href: principalHref},
		SupportedReportSet:      combinedSupportedReports(),
	}
	return response{Href: href, Propstat: []propstat{{Prop: p, Status: httpStatusOK}}}
}
