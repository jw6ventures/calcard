package dav

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// addressBookResponses appends to res the address book hierarchy at cleanPath
// down to depth.
func (b *propfindBuild) addressBookResponses(ctx context.Context, cleanPath, depth string, res []response) ([]response, error) {
	relPath := strings.Trim(strings.TrimPrefix(cleanPath, addressBookPrefix), "/")
	if relPath == "" {
		return b.addressBookHomeResponses(ctx, depth, res)
	}
	return b.addressBookMemberResponses(ctx, cleanPath, relPath, depth, res)
}

// addressBookHomeResponses appends to res the address-book home and, below depth 0, its collections.
func (b *propfindBuild) addressBookHomeResponses(ctx context.Context, depth string, res []response) ([]response, error) {
	h, user := b.h, b.user
	base := ensureCollectionHref(addressBookPrefix)
	res = h.appendMultistatusResponses(res, []response{collectionResponse(base, "Address Books")})
	if depthIncludesChildren(depth) {
		books, err := h.accessibleAddressBooks(ctx, user)
		if err != nil {
			return nil, err
		}
		principalHref := aclutil.PrincipalHref(user.ID)
		for i := range books {
			if h.multistatusBuildComplete(res) {
				break
			}
			book := &books[i]
			readable, err := h.canReadAddressBookCollection(ctx, user, book)
			if err != nil {
				return nil, err
			}
			if !readable {
				continue
			}
			href := ensureCollectionHref(addressBookCollectionResourcePath(book.ID))
			ctag := strconv.FormatInt(book.CTag, 10)
			syncToken := buildSyncToken(syncKindAddressBook, book.ID, book.UpdatedAt)
			res = h.appendMultistatusResponses(res, []response{addressBookCollectionResponse(href, book.Label(), book.Description, principalHref, syncToken, ctag)})
			if depth == depthInfinity && !h.multistatusBuildComplete(res) {
				res, err = b.appendAddressBookMembers(ctx, book, href, res)
				if err != nil {
					return nil, err
				}
			}
		}
	}
	return res, nil
}

// addressBookMemberResponses appends to res the collection or member at cleanPath, relPath below the home.
func (b *propfindBuild) addressBookMemberResponses(ctx context.Context, cleanPath, relPath, depth string, res []response) ([]response, error) {
	h, user := b.h, b.user
	segments, ok := propfindPathSegments(ctx, cleanPath, relPath)
	if !ok {
		return nil, http.ErrNotSupported
	}
	bookID, ok, err := h.resolveAddressBookID(ctx, user, strings.TrimSpace(segments[0]))
	if err != nil {
		if errors.Is(err, errAmbiguousAddressBook) {
			return nil, errAmbiguousAddressBook
		}
		if errors.Is(err, store.ErrNotFound) {
			return nil, http.ErrNotSupported
		}
		return nil, err
	}
	if !ok {
		return nil, http.ErrNotSupported
	}
	var book *store.AddressBook
	resourceName := ""
	memberReadable := true
	if len(segments) == 2 {
		resourceName, err = h.resolveMemberName(ctx, davPathAddressBook, bookID, segments[1])
		if err != nil {
			return nil, err
		}
		if resourceName == "" {
			return nil, http.ErrNotSupported
		}
		book, err = h.loadAddressBookForObjectRead(ctx, user, bookID, resourceName)
		if err != nil && isPrivilegeRefusal(err) {
			// A member the principal may not read is answered as an absent
			// one is, by the address book's own read decision.
			memberReadable = false
			book, err = h.loadAddressBookWithPrivilege(ctx, user, bookID, addressBookCollectionResourcePath(bookID), "read")
		}
	} else {
		book, err = h.loadAddressBookWithPrivilege(ctx, user, bookID, cleanPath, "read")
	}
	if err != nil {
		return nil, err
	}
	collectionHref := requestCollectionHref(cleanPath)
	if len(segments) == 2 {
		href := requestObjectHref(ctx, cleanPath)
		if !memberReadable {
			return append(res, response{Href: href, Status: httpStatusNotFound}), nil
		}
		contact, err := h.propfindAddressBookMember(ctx, book.ID, resourceName, b.dataSent(func(q *propfindPropQuery) bool { return q.AddressData != nil }))
		if err != nil {
			return nil, err
		}
		if contact == nil {
			return append(res, response{Href: href, Status: httpStatusNotFound}), nil
		}
		return append(res, resourceResponse(href, etagProp(contact.ETag, contact.RawVCard, contact.LastModified, false))), nil
	}
	href := collectionHref
	ctag := strconv.FormatInt(book.CTag, 10)
	syncToken := buildSyncToken(syncKindAddressBook, book.ID, book.UpdatedAt)
	principalHref := aclutil.PrincipalHref(user.ID)
	res = h.appendMultistatusResponses(res, []response{addressBookCollectionResponse(href, book.Label(), book.Description, principalHref, syncToken, ctag)})
	if depthIncludesChildren(depth) {
		return b.appendAddressBookMembers(ctx, book, ensureCollectionHref(href), res)
	}
	return res, nil
}

// propfindAddressBookMember is propfindCalendarMember for the contact of
// addressBookID named resourceName, its body read only for a build that
// sends address data. The content type a card is answered with does not
// depend on its VERSION, so no other property needs the body.
func (h *DavServer) propfindAddressBookMember(ctx context.Context, addressBookID int64, resourceName string, withData bool) (*store.Contact, error) {
	if withData {
		return h.store.Contacts.GetByResourceName(ctx, addressBookID, resourceName)
	}
	contacts, err := h.store.Contacts.ListMetadataByResourceNames(ctx, addressBookID, []string{resourceName})
	if err != nil || len(contacts) == 0 {
		return nil, err
	}
	return &contacts[0], nil
}

func (h *DavServer) canReadAddressBookCollection(ctx context.Context, user *store.User, book *store.AddressBook) (bool, error) {
	if book == nil {
		return false, nil
	}
	access, err := h.addressBookPrivilegeDecision(ctx, user, book, addressBookCollectionResourcePath(book.ID), "read")
	if err != nil || access != memberAccessUndecided {
		return access == memberAccessGranted, err
	}
	return !h.hasACLStore(), nil
}

// appendAddressBookMembers is appendCalendarMembers for the contacts of book.
func (b *propfindBuild) appendAddressBookMembers(ctx context.Context, book *store.AddressBook, baseHref string, responses []response) ([]response, error) {
	h := b.h
	kind := h.addressBookMemberKind(b.user, book)
	withData := b.dataSent(func(q *propfindPropQuery) bool { return q.AddressData != nil })
	build := func(responses []response, contacts []store.Contact) []response {
		return h.appendMultistatusResponses(responses, addressBookResourceResponsesLimit(baseHref, contacts, h.multistatusBuildLimit()-len(responses)))
	}
	return appendPropfindMembers(ctx, b, kind, withData, responses, build, nil,
		func(ctx context.Context, afterID int64) ([]store.Contact, error) {
			return h.store.Contacts.ListMetadataForBookPageAfter(ctx, book.ID, afterID, multistatusPageSize)
		}, func(c store.Contact) int64 { return c.ID })
}
