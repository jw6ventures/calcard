package dav

import (
	"context"
	"encoding/xml"
	"net/http"
	"path"
	"slices"
	"strings"

	aclutil "github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

// propDecorationMask controls which expensive DAV properties decorateDAVProp
// computes. Each field gates a property that requires a DB query or repeated
// privilege checks, so unrequested properties can be skipped entirely.
type propDecorationMask struct {
	lockDiscovery           bool
	acl                     bool
	currentUserPrivilegeSet bool
	owner                   bool
	// inheritedACLSet computes DAV:inherited-acl-set from the ACL a member
	// inherits from its collection, which DAV:acl reads as well to list its
	// entries as inherited ACEs. Without either that ACL is not read and the
	// property is left unset rather than empty.
	inheritedACLSet bool
	// deadProperties loads the stored dead properties (RFC 4918 §4.2) of every
	// response. Only a request that can answer one needs them: DAV:allprop,
	// DAV:propname, or a DAV:prop naming a property the server does not define.
	deadProperties bool
	// deadNames, when deadSelected is set, are the only dead properties the
	// request can be answered with: a DAV:prop answers a stored property only
	// under a name it requests outside the property table (customAnswers).
	// Unselected, every stored property is read, as DAV:allprop and
	// DAV:propname answer them all.
	deadNames    []store.QName
	deadSelected bool
	// deadNamesOnly reads the stored properties' names alone: DAV:propname
	// (RFC 4918 §9.1) sends no value, so none is read. The names are sent,
	// so budget caps the read as it caps sent values.
	deadNamesOnly bool
	// deadValuesSent says the dead property values read are sent in the
	// answer as they are rendered: DAV:allprop and DAV:prop. Only then does
	// budget cap the read of them.
	deadValuesSent bool
	// budget, when set, is the multistatus byte budget the answer is built
	// under. The dead properties read for a run of responses are read a page
	// at a time, rendered as the answer carries them and charged at what the
	// budget has left before the next page is read: properties past it cannot
	// fit the answer, so the read stops there and the decoration refuses with
	// errMultistatusTooLarge instead of holding them. The ACLs the responses
	// store stop at it the same way (applyDecoration).
	budget *multistatusByteBudget
	// deadSources, when set, bounds the stored octets of the dead property
	// values read that the answer does not carry as stored: every one read
	// when deadValuesSent is unset -- principal-match (RFC 3744 §9.3) only
	// compares them -- and otherwise those deadSourceNames names, which an
	// expand-property report (RFC 3253 §3.8) replaces hrefs in. The read is
	// charged what it returns and refused with errMultistatusTooLarge once
	// it passes what deadSources has left.
	deadSources *multistatusByteBudget
	// deadSourceNames are the selected names whose values deadSources
	// bounds when deadValuesSent is set; the rest are sent as stored and
	// charged as budget charges them.
	deadSourceNames []store.QName
}

// decorationMaskFor derives the set of expensive properties worth computing for
// a PROPFIND or REPORT selection. A specific <prop> request only needs the
// properties it names, and loads dead properties only when it names one the
// server does not define: a DAV:prop naming only defined properties is
// answered from those, whatever the resources store beside them. allprop and
// compatibility (nil) requests compute every value; propname reads the dead
// properties' names alone.
func decorationMaskFor(req *propfindRequest) propDecorationMask {
	if req != nil && req.PropName != nil {
		return propDecorationMask{deadProperties: true, deadNamesOnly: true}
	}
	if req == nil || req.Prop == nil {
		return propDecorationMask{lockDiscovery: true, acl: true, currentUserPrivilegeSet: true, owner: true, inheritedACLSet: true, deadProperties: true, deadValuesSent: req != nil}
	}
	custom := req.selected().custom
	names := make([]store.QName, len(custom))
	for i, name := range custom {
		names[i] = store.QName{NamespaceURI: name.Space, LocalName: name.Local}
	}
	return propDecorationMask{
		lockDiscovery:           req.Prop.LockDiscovery != nil,
		acl:                     req.Prop.ACLProp != nil,
		currentUserPrivilegeSet: req.Prop.CurrentUserPrivilegeSet != nil,
		owner:                   req.Prop.Owner != nil || req.Prop.ACLProp != nil,
		inheritedACLSet:         req.Prop.InheritedACLSet != nil,
		deadProperties:          len(names) > 0,
		deadNames:               names,
		deadSelected:            true,
		deadValuesSent:          true,
	}
}

// reportUndecoratedProperties are the properties a REPORT's resource response
// carries as built, which decoratePropfindResponses neither adds nor changes.
var reportUndecoratedProperties = map[string]bool{
	"d:getetag":                   true,
	"d:getcontenttype":            true,
	"d:getlastmodified":           true,
	"d:resourcetype":              true,
	"d:supported-report-set":      true,
	"cal:calendar-data":           true,
	"cal:supported-collation-set": true,
	"card:address-data":           true,
}

// reportNeedsDecoration reports whether a REPORT's selection names a property
// decoratePropfindResponses supplies. One that names only properties its
// responses carry as built -- the common DAV:getetag with calendar or address
// data -- is answered without the per-response path resolution, privilege
// and lock reads the decoration costs.
func reportNeedsDecoration(req *propfindRequest) bool {
	if req == nil {
		return false
	}
	if req.Prop == nil {
		return true
	}
	selection := req.selected()
	if len(selection.custom) > 0 {
		return true
	}
	for _, spec := range selection.specs {
		if !reportUndecoratedProperties[spec.emptyName.Local] {
			return true
		}
	}
	return false
}

func (h *DavServer) decoratePropfindResponses(ctx context.Context, r *http.Request, user *store.User, responses []response, mask propDecorationMask) error {
	if _, exceeded := h.capMultistatusResponses(responses); exceeded {
		return nil
	}
	decoration, err := h.prepareDecoration(ctx, user, responses, mask)
	if err != nil {
		return err
	}
	return h.applyDecoration(decoration, r, user, responses, mask)
}

// propDecoration is what decorating a run of responses reads once for all of
// them: their dead properties, and, for a run of more than one, the ACL
// entries and locks the per-response decoration then reads from batch
// indexes rather than a query each. It depends on the responses' hrefs alone,
// so a REPORT prepares it for a batch before it builds the responses and then
// finishes each one as it is built.
type propDecoration struct {
	// ctx carries the lock batch index when one was read.
	ctx  context.Context
	dead map[string][]store.DeadProperty
}

// prepareDecoration reads what decorating responses under mask takes. Only
// each response's href is read, and whether it carries a propstat.
func (h *DavServer) prepareDecoration(ctx context.Context, user *store.User, responses []response, mask propDecorationMask) (propDecoration, error) {
	decoration := propDecoration{ctx: ctx}
	if mask.deadProperties {
		var err error
		decoration.dead, err = h.deadPropertiesForResponses(ctx, user, responses, mask)
		if err != nil {
			return propDecoration{}, err
		}
	}
	if (mask.acl || mask.currentUserPrivilegeSet) && len(responses) > 1 {
		if err := h.prefetchPropfindACLEntries(ctx, user, responses); err != nil {
			return propDecoration{}, err
		}
	}
	// When lock discovery is requested across multiple responses, prefetch every
	// relevant lock in one query so each response's lockDiscoveryForPath reads
	// from the batch index rather than issuing its own query.
	if mask.lockDiscovery && len(responses) > 1 {
		batchCtx, err := h.prefetchLockBatchIndex(ctx, responses)
		if err != nil {
			return propDecoration{}, err
		}
		decoration.ctx = batchCtx
	}
	return decoration, nil
}

// applyDecoration decorates responses from what prepareDecoration read for a
// run of responses holding them. It refuses with errMultistatusTooLarge once
// the ACLs they store pass what mask.budget has left.
func (h *DavServer) applyDecoration(decoration propDecoration, r *http.Request, user *store.User, responses []response, mask propDecorationMask) error {
	ctx, deadByPath := decoration.ctx, decoration.dead
	storedACEs := 0
	for i := range responses {
		if len(responses[i].Propstat) == 0 {
			continue
		}
		resourcePath := normalizeDAVHref(responses[i].Href)
		requestPath := resourcePath
		canonicalPath, canonicalErr := h.canonicalDAVPath(ctx, user, resourcePath)
		if canonicalErr == nil && canonicalPath != "" {
			resourcePath = canonicalPath
			requestPath = requestPathForCanonical(canonicalPath)
		}
		for j := range responses[i].Propstat {
			if responses[i].Propstat[j].Status != httpStatusOK {
				continue
			}
			if err := h.decorateDAVProp(ctx, user, resourcePath, requestPath, &responses[i].Propstat[j].Prop, mask); err != nil {
				return err
			}
			// The responses are charged to the budget only once all are
			// decorated: ACLs that alone pass what it has left cannot fit the
			// answer, so no more of them are built.
			if acl := responses[i].Propstat[j].Prop.ACL; mask.budget != nil && acl != nil {
				if storedACEs += len(acl.StoredACEs); storedACEs > max(mask.budget.remaining, 0) {
					return errMultistatusTooLarge
				}
			}
			for _, property := range deadByPath[resourcePath] {
				responses[i].Propstat[j].Prop.setCustomXMLProperty(XMLProperty{
					Name:  xml.Name{Space: property.NamespaceURI, Local: property.LocalName},
					Value: rawXMLValue(property.InnerXML),
				})
			}
			if r != nil {
				if err := h.davRegistry().decoratePropfind(RequestContext{
					Context: ctx,
					User:    user,
					Request: r,
					Path:    resourcePath,
				}, &PropfindProperties{
					href: resourcePath,
					prop: &responses[i].Propstat[j].Prop,
				}); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// prefetchPropfindACLEntries plans the reads of the ACL of each response's
// resource and, for a member, of its collection, that the request's ACL cache
// does not hold, and makes the first: the only one unless the ACLs hold more
// than maxACLEntriesPerRead entries, in which case aclEntriesForResource makes
// each next one as the decoration reaches a resource past the last. A path the
// cache already holds is not read again: the cache holds what the store
// answered for it earlier in the request, and every write that changes an ACL
// drops the cache (invalidateDAVRequestState), so the path is then read again.
func (h *DavServer) prefetchPropfindACLEntries(ctx context.Context, user *store.User, responses []response) error {
	cache := aclEntryCacheFromContext(ctx)
	if !h.hasACLStore() || cache == nil {
		return nil
	}
	var collections, resources orderedSet
	for _, response := range responses {
		resourcePath, err := h.canonicalDAVHref(ctx, user, response.Href)
		if err != nil {
			return err
		}
		if resourcePath = cleanDAVPath(resourcePath); !aclCacheKey(resourcePath) {
			continue
		}
		if target := parseDAVTarget(resourcePath); target.Valid && target.Resource {
			collections.add(path.Dir(resourcePath))
		}
		resources.add(resourcePath)
	}
	// Every member is decorated from its collection's ACL as well, so that is
	// kept for the request rather than with the run it is read in.
	inherited := slices.Clone(collections.items)
	cache.keepPlanned(inherited)
	paths := collections
	for _, resourcePath := range resources.items {
		paths.add(resourcePath)
	}
	planned := slices.DeleteFunc(paths.items, func(resourcePath string) bool {
		_, cached := cache.get(resourcePath)
		return cached
	})
	if len(planned) == 0 {
		return nil
	}
	cache.plan(planned)
	if err := h.readPlannedACLEntries(ctx, cache, planned); err != nil {
		return err
	}
	cache.keepPlanned(inherited)
	return nil
}

// decorateDAVProp fills the computed properties of the resource at the
// canonical resourcePath, which a request names by requestPath. Checks that
// canonicalize the path they are given take requestPath: a canonical object
// path would lose its name's own extension to them.
func (h *DavServer) decorateDAVProp(ctx context.Context, user *store.User, resourcePath, requestPath string, p *prop, mask propDecorationMask) error {
	if p == nil || resourcePath == "" || !strings.HasPrefix(resourcePath, davRootPath) {
		return nil
	}

	// These are static or cheap to build, so always populate them.
	p.SupportedLock = defaultSupportedLock()
	p.SupportedPrivilegeSet = defaultSupportedPrivilegeSet()
	p.PrincipalCollectionSet = &hrefListProp{Href: []string{principalPrefix + "/"}}
	p.Group = &hrefProp{}
	p.ACLRestrictions = &aclRestrictionsProp{NoInvert: &struct{}{}}
	inheritedACLPath := inheritedACLSourcePath(resourcePath)
	var inheritedEntries []store.ACLEntry
	if mask.inheritedACLSet || mask.acl {
		p.InheritedACLSet = &hrefListProp{}
		if inheritedACLPath != "" && h.hasACLStore() {
			var err error
			inheritedEntries, err = h.aclEntriesForResource(ctx, inheritedACLPath)
			if err != nil {
				return err
			}
			if len(inheritedEntries) != 0 {
				p.InheritedACLSet.Href = []string{ensureCollectionHref(inheritedACLPath)}
			}
		}
	}
	if strings.HasPrefix(cleanDAVPath(resourcePath), principalPrefix+"/") {
		p.AlternateURISet = &hrefListProp{}
		p.GroupMembership = &hrefListProp{}
	}
	ownerHref := ""
	if mask.owner && user != nil {
		var err error
		ownerHref, err = h.ownerPrincipalForPath(ctx, user, resourcePath)
		if err != nil {
			return err
		}
		if ownerHref != "" {
			p.Owner = &hrefProp{Href: ownerHref}
		}
	}

	if mask.lockDiscovery {
		lockDiscovery, err := h.lockDiscoveryForPath(ctx, requestPath)
		if err != nil {
			return err
		}
		p.LockDiscovery = lockDiscovery
	}

	if mask.acl {
		allowed, err := h.checkACLPrivilege(ctx, user, requestPath, "read-acl")
		if err != nil {
			return err
		}
		if !allowed {
			p.aclForbidden = true
		} else {
			var entries []store.ACLEntry
			if h.hasACLStore() {
				entries, err = h.aclEntriesForResource(ctx, resourcePath)
				if err != nil {
					return err
				}
			}
			p.ACL = &aclProp{}
			if ownerHref != "" {
				p.ACL.ACE = []aceResp{protectedOwnerACEForPath(ctx, resourcePath, ownerHref)}
			}
			if p.ACL.StoredACEs, err = encodeACEs(entries, nil); err != nil {
				return err
			}
			if p.ACL.InheritedACEs, err = inheritedACEs(ctx, inheritedACLPath, inheritedEntries); err != nil {
				return err
			}
		}
	}

	if user != nil && p.CurrentUserPrincipal == nil {
		principalHref := aclutil.PrincipalHref(user.ID)
		p.CurrentUserPrincipal = &hrefProp{Href: principalHref}
		p.CurrentUserPrincipalURL = &hrefProp{Href: principalHref}
	}
	if mask.currentUserPrivilegeSet && user != nil {
		allowed, err := h.checkACLPrivilege(ctx, user, requestPath, "read-current-user-privilege-set")
		if err != nil {
			return err
		}
		if !allowed {
			p.CurrentUserPrivilegeSet = nil
			p.currentUserPrivilegesForbidden = true
		} else {
			resolveSet := h.store == nil || h.store.ACLEntries != nil || p.CurrentUserPrivilegeSet == nil
			if !resolveSet {
				owner, err := h.isResourceOwner(ctx, user, resourcePath)
				if err != nil {
					return err
				}
				resolveSet = owner
			}
			if resolveSet {
				// CalendarPrivileges omits ACL-management privileges, so stored ACLs
				// must still supply the complete property even when a preset exists.
				privileges, err := h.currentUserPrivilegeSetForPath(ctx, user, requestPath)
				if err != nil {
					return err
				}
				p.CurrentUserPrivilegeSet = privileges
			}
		}
	}

	return nil
}
