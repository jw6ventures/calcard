package dav

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
)

type privilegeRequirementError struct {
	cause error
	// href is the decoded path of the resource; writeNeedPrivileges escapes it.
	href            string
	privilege       string
	concealNotFound bool
}

func (e *privilegeRequirementError) Error() string {
	return fmt.Sprintf("%s privilege required on %s: %v", e.privilege, e.href, e.cause)
}

func (e *privilegeRequirementError) Unwrap() error { return e.cause }

func requirePrivilegeAt(err error, resourcePath, privilege string) error {
	if err == nil {
		return nil
	}
	return &privilegeRequirementError{cause: err, href: cleanDAVPath(resourcePath), privilege: privilege}
}

func requirePrivatePrivilegeAt(err error, resourcePath, privilege string) error {
	if err == nil {
		return nil
	}
	return &privilegeRequirementError{cause: err, href: cleanDAVPath(resourcePath), privilege: privilege, concealNotFound: true}
}

// refusalNamesPrivilege reports whether writePrivilegeRequirementError answers
// err with DAV:need-privileges, the answer that admits there is a resource to
// refuse, rather than with 404 or 500.
func refusalNamesPrivilege(err error) bool {
	var requirement *privilegeRequirementError
	return errors.As(err, &requirement) && isPrivilegeRefusal(requirement.cause) && !requirement.concealNotFound
}

func writePrivilegeRequirementError(w http.ResponseWriter, err error) bool {
	var requirement *privilegeRequirementError
	if !errors.As(err, &requirement) {
		return false
	}
	switch {
	case errors.Is(requirement.cause, store.ErrNotFound) && !isPrivilegeNotGranted(requirement.cause):
		http.Error(w, "not found", http.StatusNotFound)
	case (errors.Is(requirement.cause, errForbidden) || isPrivilegeNotGranted(requirement.cause)) && !requirement.concealNotFound:
		writeNeedPrivileges(w, requirement.href, requirement.privilege)
	case errors.Is(requirement.cause, errForbidden) || isPrivilegeNotGranted(requirement.cause):
		http.Error(w, "not found", http.StatusNotFound)
	default:
		writeServerFailure(w, err, "failed to evaluate privileges")
	}
	return true
}

// writeNeedPrivileges answers 403 DAV:need-privileges for resourcePath, a
// decoded path, which the response names by its href.
func writeNeedPrivileges(w http.ResponseWriter, resourcePath, privilege string) {
	var escapedHref strings.Builder
	_ = xml.EscapeText(&escapedHref, []byte(escapeDAVPath(cleanDAVPath(resourcePath))))
	privilegeXML := davPrivilegeErrorElement(privilege)
	w.Header().Set("Content-Type", "application/xml; charset=utf-8")
	w.WriteHeader(http.StatusForbidden)
	_, _ = fmt.Fprintf(w, `<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:need-privileges><D:resource><D:href>%s</D:href><D:privilege>%s</D:privilege></D:resource></D:need-privileges></D:error>`, escapedHref.String(), privilegeXML)
}

func davPrivilegeErrorElement(privilege string) string {
	switch privilege {
	case "read", "write", "write-content", "write-properties", "read-acl", "read-current-user-privilege-set", "write-acl", "bind", "unbind", "unlock", "all":
		return "<D:" + privilege + "/>"
	case "read-free-busy":
		return "<C:read-free-busy/>"
	default:
		return "<D:all/>"
	}
}

var errPrivilegeNotGranted = fmt.Errorf("privilege not granted: %w", store.ErrNotFound)

// requirePrivilegeDecision turns the (allowed, denied) result of a privilege
// decision into the standard error contract shared by the require*Privilege
// helpers: nil when allowed, errForbidden when explicitly denied, and
// errPrivilegeNotGranted otherwise. That sentinel still matches
// store.ErrNotFound so existing privacy-preserving callers fail closed, while
// method handlers can distinguish an absent resource from a missing privilege.
func requirePrivilegeDecision(allowed, denied bool, err error) error {
	if err != nil {
		return err
	}
	if allowed {
		return nil
	}
	if denied {
		return errForbidden
	}
	return errPrivilegeNotGranted
}

func isPrivilegeNotGranted(err error) bool {
	return errors.Is(err, errPrivilegeNotGranted)
}

// isPrivilegeRefusal reports whether err refuses a privilege, as opposed to
// failing to resolve the resource or to evaluate the privilege.
func isPrivilegeRefusal(err error) bool {
	return errors.Is(err, errForbidden) || isPrivilegeNotGranted(err)
}

// existingObjectWriteRefusal returns the answer to a request refused with
// refusal on the existing object at cleanPath. A principal that may not read
// the object is given answerAsAbsent's answer, the one the same request gets
// when no object is at cleanPath, so the refusal does not disclose that the
// object exists. A refusal that already answers as for a missing resource
// stands. So does refusal when answerAsAbsent returns nil, meaning that request
// would succeed: a principal that may create the member can learn whether it
// exists however this request is answered, by creating it or, creating
// nothing, by a write whose body the collection refuses, which is refused for
// its body when the member is absent and for the privilege when it exists.
func (h *DavServer) existingObjectWriteRefusal(ctx context.Context, user *store.User, cleanPath string, refusal error, answerAsAbsent func() error) error {
	if !refusalNamesPrivilege(refusal) {
		return refusal
	}
	readable, err := h.canReadObjectAt(ctx, user, cleanPath)
	if err != nil {
		return requirePrivilegeAt(err, cleanPath, "read")
	}
	if readable {
		return refusal
	}
	if absent := answerAsAbsent(); absent != nil {
		return absent
	}
	return refusal
}
