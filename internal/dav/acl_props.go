package dav

import (
	"bytes"
	"context"
	"encoding/xml"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// PROPFIND ACL property helpers

// supportedPrivilegeSetValue is built once and shared read-only; callers only
// encode it.
var supportedPrivilegeSetValue = newSupportedPrivilegeSet()

func defaultSupportedPrivilegeSet() *supportedPrivilegeSetProp { return supportedPrivilegeSetValue }

func newSupportedPrivilegeSet() *supportedPrivilegeSetProp {
	return &supportedPrivilegeSetProp{
		SupportedPrivileges: []supportedPrivilege{
			{
				Privilege:   supportedPrivilegeType{All: &struct{}{}},
				Description: aclPrivilegeDescription("All privileges"),
				SubPrivs: []supportedPrivilege{
					{
						Privilege:   supportedPrivilegeType{Read: &struct{}{}},
						Description: aclPrivilegeDescription("Read access"),
						SubPrivs: []supportedPrivilege{
							{Privilege: supportedPrivilegeType{ReadFreeBusy: &struct{}{}}, Description: aclPrivilegeDescription("Read free-busy data")},
							{Privilege: supportedPrivilegeType{ReadCurrentUserPrivilegeSet: &struct{}{}}, Description: aclPrivilegeDescription("Read current user privilege set")},
						},
					},
					{
						Privilege:   supportedPrivilegeType{Write: &struct{}{}},
						Description: aclPrivilegeDescription("Write access"),
						SubPrivs: []supportedPrivilege{
							{Privilege: supportedPrivilegeType{WriteContent: &struct{}{}}, Description: aclPrivilegeDescription("Write resource content")},
							{Privilege: supportedPrivilegeType{WriteProperties: &struct{}{}}, Description: aclPrivilegeDescription("Write properties")},
							{Privilege: supportedPrivilegeType{Bind: &struct{}{}}, Description: aclPrivilegeDescription("Create child resources")},
							{Privilege: supportedPrivilegeType{Unbind: &struct{}{}}, Description: aclPrivilegeDescription("Delete child resources")},
						},
					},
					{Privilege: supportedPrivilegeType{ReadACL: &struct{}{}}, Description: aclPrivilegeDescription("Read ACL")},
					{
						Privilege:   supportedPrivilegeType{WriteACL: &struct{}{}},
						Description: aclPrivilegeDescription("Write ACL"),
					},
					{Privilege: supportedPrivilegeType{Unlock: &struct{}{}}, Description: aclPrivilegeDescription("Remove write locks")},
				},
			},
		},
	}
}

func aclPrivilegeDescription(value string) langString {
	return langString{Value: value, Lang: "en"}
}

func buildACLPropFromEntries(entries []store.ACLEntry) *aclProp {
	if len(entries) == 0 {
		return &aclProp{}
	}

	var aces []aceResp
	currentPosition := -1
	var currentPrincipal string
	var currentGrant bool
	for _, entry := range entries {
		privilege := privilegeNameToResp(entry.Privilege)
		normalizedPrincipal := acl.NormalizePrincipalHref(entry.PrincipalHref)
		if len(aces) == 0 || entry.Position != currentPosition || normalizedPrincipal != currentPrincipal || entry.IsGrant != currentGrant {
			ace := aceResp{Principal: principalRespFromStored(entry.PrincipalHref)}
			if entry.IsGrant {
				ace.Grant = &aceGrantResp{}
			} else {
				ace.Deny = &aceDenyResp{}
			}
			aces = append(aces, ace)
			currentPrincipal = normalizedPrincipal
			currentGrant = entry.IsGrant
			currentPosition = entry.Position
		}
		last := &aces[len(aces)-1]
		if entry.IsGrant {
			last.Grant.Privileges = append(last.Grant.Privileges, privilege)
		} else {
			last.Deny.Privileges = append(last.Deny.Privileges, privilege)
		}
	}

	return &aclProp{ACE: aces}
}

// inheritedACEs encodes entries, the ACL of the collection at collectionPath,
// as the inherited ACEs DAV:acl lists on each of its members. The encoding is
// kept for the rest of the request.
func inheritedACEs(ctx context.Context, collectionPath string, entries []store.ACLEntry) ([]byte, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	cache := aclEntryCacheFromContext(ctx)
	if cache != nil {
		if encoded, ok := cache.inheritedACEs(collectionPath); ok {
			return encoded, nil
		}
	}
	encoded, err := encodeACEs(entries, &aceInheritedResp{Href: ensureCollectionHref(collectionPath)})
	if err != nil {
		return nil, err
	}
	if cache != nil {
		cache.putInheritedACEs(collectionPath, encoded)
	}
	return encoded, nil
}

// encodeACEs encodes entries, one resource's ACL, as the DAV:ace elements
// DAV:acl lists them in, marked inherited when it is set.
func encodeACEs(entries []store.ACLEntry, inherited *aceInheritedResp) ([]byte, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	var encoded bytes.Buffer
	encoder := xml.NewEncoder(&encoded)
	for _, ace := range buildACLPropFromEntries(entries).ACE {
		ace.Inherited = inherited
		if err := encoder.EncodeElement(ace, xml.StartElement{Name: xml.Name{Local: "d:ace"}}); err != nil {
			return nil, err
		}
	}
	if err := encoder.Flush(); err != nil {
		return nil, err
	}
	return encoded.Bytes(), nil
}

// protectedOwnerACEForPath reports the ACE an owner holds on a resource. That
// is DAV:all everywhere except the generated birthday collection, which is
// read-only for everyone including its owner, so DAV:acl and
// DAV:current-user-privilege-set agree about it.
func protectedOwnerACEForPath(ctx context.Context, resourcePath, ownerHref string) aceResp {
	names := []string{"all"}
	if isBirthdayCalendarPath(ctx, resourcePath) {
		names = birthdayCalendarPrivilegeNames
	}
	privileges := make([]acePrivilegeResp, 0, len(names))
	for _, name := range names {
		privileges = append(privileges, privilegeNameToResp(name))
	}
	return aceResp{
		Principal: acePrincipalResp{Href: ownerHref},
		Grant:     &aceGrantResp{Privileges: privileges},
		Protected: &struct{}{},
	}
}

func principalRespFromStored(principal string) acePrincipalResp {
	switch acl.NormalizePrincipalHref(principal) {
	case acl.PrincipalAll:
		return acePrincipalResp{All: &struct{}{}}
	case acl.PrincipalAuthenticated:
		return acePrincipalResp{Authenticated: &struct{}{}}
	case acl.PrincipalUnauthenticated:
		return acePrincipalResp{Unauthenticated: &struct{}{}}
	case acl.PrincipalPropertyOwner:
		return acePrincipalResp{Property: &acePrincipalPropertyResp{Owner: &struct{}{}}}
	case acl.PrincipalPropertyGroup:
		return acePrincipalResp{Property: &acePrincipalPropertyResp{Group: &struct{}{}}}
	case acl.PrincipalSelf:
		return acePrincipalResp{Self: &struct{}{}}
	default:
		return acePrincipalResp{Href: principal}
	}
}

func privilegeNameToResp(name string) acePrivilegeResp {
	var p acePrivilegeResp
	switch name {
	case "read":
		p.Read = &struct{}{}
	case "write":
		p.Write = &struct{}{}
	case "write-content":
		p.WriteContent = &struct{}{}
	case "write-properties":
		p.WriteProperties = &struct{}{}
	case "read-acl":
		p.ReadACL = &struct{}{}
	case "read-current-user-privilege-set":
		p.ReadCurrentUserPrivilegeSet = &struct{}{}
	case "write-acl":
		p.WriteACL = &struct{}{}
	case "unlock":
		p.Unlock = &struct{}{}
	case "bind":
		p.Bind = &struct{}{}
	case "unbind":
		p.Unbind = &struct{}{}
	case "read-free-busy":
		p.ReadFreeBusy = &struct{}{}
	case "all":
		p.All = &struct{}{}
	}
	return p
}
