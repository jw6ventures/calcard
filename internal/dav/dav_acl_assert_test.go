package dav

import (
	"encoding/xml"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
)

// privileges returns the privilege QNames carried by DAV:current-user-privilege-set
// (RFC 3744 §5.4), each of which is wrapped in its own DAV:privilege element.
func (r davResponse) privileges(t *testing.T) []xml.Name {
	t.Helper()
	set := r.assertPropStatus(t, davQN("current-user-privilege-set"), http.StatusOK)
	var granted []xml.Name
	for _, priv := range set.Children {
		if priv.Name != davQN("privilege") {
			t.Errorf("current-user-privilege-set child = %s, want %s", qnString(priv.Name), qnString(davQN("privilege")))
			continue
		}
		if len(priv.Children) != 1 {
			t.Errorf("DAV:privilege wraps %d elements, want exactly 1: %s", len(priv.Children), qnList(priv.childNames()))
			continue
		}
		granted = append(granted, priv.Children[0].Name)
	}
	return granted
}

// supportedPrivileges walks DAV:supported-privilege-set (RFC 3744 §5.3) and
// returns one slash-joined path per privilege, naming each privilege beneath
// the privileges that aggregate it.
//
// Membership cannot express aggregation, which is what RFC 4791 §6.1.1 requires
// of CALDAV:read-free-busy: a server advertising read and read-free-busy as two
// unrelated privileges satisfies every containment check and still does not
// aggregate one in the other. Paths do express it.
func (r davResponse) supportedPrivileges(t *testing.T) []string {
	t.Helper()
	set := r.assertPropStatus(t, davQN("supported-privilege-set"), http.StatusOK)

	var paths []string
	var walk func(prefix string, el davElement)
	walk = func(prefix string, el davElement) {
		// <!ELEMENT supported-privilege
		//           (privilege, abstract?, description, supported-privilege*) >
		if err := checkChildModel(el,
			bound(davQN("privilege"), 1, 1),
			bound(davQN("abstract"), 0, 1),
			bound(davQN("description"), 1, 1),
			bound(davQN("supported-privilege"), 0, unbounded),
		); err != nil {
			t.Errorf("RFC 3744 §5.3: %v", err)
			return
		}
		privilege := el.child(t, davQN("privilege"))
		if len(privilege.Children) != 1 {
			t.Errorf("DAV:privilege wraps %d elements, want exactly 1: %s",
				len(privilege.Children), qnList(privilege.childNames()))
			return
		}
		privilegeName := privilege.Children[0]
		if strings.TrimSpace(privilegeName.Text) != "" || len(privilegeName.Children) != 0 {
			t.Errorf("RFC 3744 §3.1: privilege %s is not an empty element", qnString(privilegeName.Name))
			return
		}
		path := qnString(privilegeName.Name)
		if prefix != "" {
			path = prefix + "/" + path
		}
		paths = append(paths, path)
		for _, child := range el.Children {
			if child.Name == davQN("supported-privilege") {
				walk(path, child)
			}
		}
	}

	for _, child := range set.Children {
		if child.Name != davQN("supported-privilege") {
			t.Errorf("supported-privilege-set child = %s, want %s",
				qnString(child.Name), qnString(davQN("supported-privilege")))
			continue
		}
		walk("", child)
	}
	sort.Strings(paths)
	return paths
}

// assertSupportedPrivileges asserts the exact aggregation hierarchy, each entry
// naming a privilege by the path of aggregates that contain it.
func (r davResponse) assertSupportedPrivileges(t *testing.T, want ...string) {
	t.Helper()
	got := r.supportedPrivileges(t)
	sortedWant := append([]string(nil), want...)
	sort.Strings(sortedWant)
	if strings.Join(got, "\n") != strings.Join(sortedWant, "\n") {
		t.Errorf("supported-privilege-set = %v, want %v", got, sortedWant)
	}
}

// checkExactlyOne reports an error unless el carries exactly one child drawn
// from names. The RFC 3744 ACE models spell alternations — (principal | invert)
// and (grant | deny) — which checkChildModel cannot express: it bounds each name
// on its own, and "one of these, and not the others" is a constraint across
// names.
func checkExactlyOne(el davElement, names ...xml.Name) error {
	var found []xml.Name
	for _, child := range el.Children {
		for _, name := range names {
			if child.Name == name {
				found = append(found, child.Name)
			}
		}
	}
	if len(found) != 1 {
		return fmt.Errorf("%s carries %s, want exactly one of %s",
			qnString(el.Name), qnList(found), qnList(names))
	}
	return nil
}

// checkACEModel validates a DAV:ace against RFC 3744 §5.5:
//
//	<!ELEMENT ace ((principal | invert), (grant|deny), protected?, inherited?)>
//
// Both alternations carry weight for a reader of the ACE. An ACE naming two
// principals says which of them the privileges apply to only by the order it
// happens to serialize them in, and one carrying both a DAV:grant and a
// DAV:deny says the opposite of itself.
func checkACEModel(ace davElement) error {
	if err := checkChildModel(ace,
		bound(davQN("principal"), 0, 1),
		bound(davQN("invert"), 0, 1),
		bound(davQN("grant"), 0, 1),
		bound(davQN("deny"), 0, 1),
		bound(davQN("protected"), 0, 1),
		bound(davQN("inherited"), 0, 1),
	); err != nil {
		return err
	}
	if err := checkExactlyOne(ace, davQN("principal"), davQN("invert")); err != nil {
		return err
	}
	return checkExactlyOne(ace, davQN("grant"), davQN("deny"))
}

// checkACEPrincipalModel validates a DAV:principal against RFC 3744 §5.5.1:
//
//	<!ELEMENT principal (href | all | authenticated | unauthenticated
//	                     | property | self)>
func checkACEPrincipalModel(principal davElement) error {
	forms := []xml.Name{
		davQN("href"), davQN("all"), davQN("authenticated"),
		davQN("unauthenticated"), davQN("property"), davQN("self"),
	}
	bounds := make([]childBound, len(forms))
	for i, form := range forms {
		bounds[i] = bound(form, 0, 1)
	}
	if err := checkChildModel(principal, bounds...); err != nil {
		return err
	}
	return checkExactlyOne(principal, forms...)
}

// checkPrivilegeContainerModel validates a DAV:grant or DAV:deny against
// RFC 3744 §5.5.2:
//
//	<!ELEMENT grant (privilege+)>
//	<!ELEMENT deny (privilege+)>
//
// DAV:privilege is declared ANY, but every privilege RFC 3744 §3 and RFC 4791
// §6.1 define is one element naming it, so a DAV:privilege wrapping none or
// several is a serialization no client can read as a privilege.
func checkPrivilegeContainerModel(el davElement) error {
	if err := checkChildModel(el, bound(davQN("privilege"), 1, unbounded)); err != nil {
		return err
	}
	for _, privilege := range el.Children {
		if len(privilege.Children) != 1 {
			return fmt.Errorf("%s carries a DAV:privilege wrapping %d elements, want exactly 1: %s",
				qnString(el.Name), len(privilege.Children), qnList(privilege.childNames()))
		}
	}
	return nil
}

// aces returns the DAV:ace children of DAV:acl (RFC 3744 §5.5), asserting the
// property is served at 200, that it carries nothing but ACEs, and that each
// ACE matches its content model. The model check belongs here rather than in
// the extractors below, so an ACE reaches them only once it is known to hold a
// single principal and a single grant-or-deny.
func (r davResponse) aces(t *testing.T) []davElement {
	t.Helper()
	acl := r.assertPropStatus(t, davQN("acl"), http.StatusOK)
	for _, ace := range acl.Children {
		if ace.Name != davQN("ace") {
			t.Errorf("DAV:acl child = %s, want %s", qnString(ace.Name), qnString(davQN("ace")))
			continue
		}
		if err := checkACEModel(ace); err != nil {
			t.Errorf("RFC 3744 §5.5: %v", err)
		}
	}
	return acl.Children
}

// acePrincipals returns the QNames identifying an ACE's DAV:principal, after
// checking it against RFC 3744 §5.5.1. The result is a slice because §5.5.1
// admits a DAV:href as well as the special DAV:all, DAV:authenticated,
// DAV:unauthenticated, DAV:property and DAV:self elements, and the caller
// compares against whichever form it expects; the model check is what stops a
// principal naming two of them from reading as the first.
//
// An ACE that wraps its principal in DAV:invert is reported here as an ACE with
// no DAV:principal. CalCard emits none, and a test asserting about one would be
// asserting about the inverted set rather than the named principal.
func acePrincipals(t *testing.T, ace davElement) []xml.Name {
	t.Helper()
	principal := ace.child(t, davQN("principal"))
	if err := checkACEPrincipalModel(principal); err != nil {
		t.Errorf("RFC 3744 §5.5.1: %v", err)
	}
	return principal.childNames()
}

// acePrivileges returns the privilege QNames under an ACE's container, which is
// DAV:grant or DAV:deny, after checking it against RFC 3744 §5.5.2. Each
// privilege is wrapped in its own DAV:privilege.
func acePrivileges(t *testing.T, ace davElement, container xml.Name) []xml.Name {
	t.Helper()
	el := ace.child(t, container)
	if err := checkPrivilegeContainerModel(el); err != nil {
		t.Errorf("RFC 3744 §5.5.2: %v", err)
		return nil
	}
	granted := make([]xml.Name, 0, len(el.Children))
	for _, privilege := range el.Children {
		granted = append(granted, privilege.Children[0].Name)
	}
	return granted
}

// assertPrivileges asserts the exact set of privileges the response grants.
// RFC 4791 §6.1.1 lets CALDAV:read-free-busy be aggregated inside DAV:read, and
// an aggregated child is not part of this set: it is DAV:read that is granted.
func (r davResponse) assertPrivileges(t *testing.T, want ...xml.Name) {
	t.Helper()
	if got := qnList(r.privileges(t)); got != qnList(want) {
		t.Errorf("current-user-privilege-set grants %s, want %s", got, qnList(want))
	}
}

// assertHasPrivilege asserts want is among the granted privileges. It is a
// containment check, not an exact-set check, because the aggregate privileges a
// server chooses to enumerate alongside it are its own business.
func (r davResponse) assertHasPrivilege(t *testing.T, want xml.Name) {
	t.Helper()
	granted := r.privileges(t)
	for _, p := range granted {
		if p == want {
			return
		}
	}
	t.Errorf("current-user-privilege-set grants %s, want it to include %s", qnList(granted), qnString(want))
}
