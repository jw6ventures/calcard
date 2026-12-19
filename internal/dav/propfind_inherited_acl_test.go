package dav

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// inheritedACLSelections are the PROPFIND selection modes, each marked by
// whether its answer carries the ACL a member inherits from its collection:
// DAV:inherited-acl-set names the collection when that ACL has entries, and
// DAV:acl lists them as inherited ACEs. propname sends no value.
var inheritedACLSelections = []struct {
	name           string
	body           string
	needsInherited bool
}{
	{"getetag", propfindSelectorBody(`<D:getetag/>`), false},
	{"owner and displayname", propfindSelectorBody(`<D:owner/><D:displayname/><D:supportedlock/><D:acl-restrictions/>`), false},
	{"propname", `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:propname/></D:propfind>`, false},
	{"acl", propfindSelectorBody(`<D:acl/>`), true},
	{"inherited-acl-set", propfindSelectorBody(`<D:inherited-acl-set/>`), true},
	{"allprop", `<?xml version="1.0" encoding="utf-8"?><D:propfind xmlns:D="DAV:"><D:allprop/></D:propfind>`, true},
}

// inheritedACLTargets are PROPFINDs answering for members of calendar 1,
// whose collection's ACL they inherit.
var inheritedACLTargets = []struct{ name, target, depth string }{
	{"member Depth:0", roundTripCollection + "event-1.ics", "0"},
	{"collection Depth:1", roundTripCollection, "1"},
}

// collectionACLReads counts the ACL reads naming calendar 1's own path, the
// one its members inherit.
func (r *pathRecordingACLRepo) collectionACLReads() int {
	n := 0
	for _, paths := range r.batches {
		if slices.Contains(paths, "/dav/calendars/1") {
			n++
		}
	}
	return n
}

// The owner's privileges on calendar 1's members do not come from its ACL, so
// the collection's ACL is read only for a selection whose answer carries it.
func TestOwnerPropfindReadsInheritedACLOnlyWhenSelected(t *testing.T) {
	for _, target := range inheritedACLTargets {
		for _, selection := range inheritedACLSelections {
			t.Run(target.name+"/"+selection.name, func(t *testing.T) {
				f := newRoundTripFixture()
				rr := serveDirectAs(f.h, roundTripOwner, "PROPFIND", target.target, target.depth, selection.body)
				if rr.Code != http.StatusMultiStatus {
					t.Fatalf("status = %d, want 207; body: %s", rr.Code, rr.Body.String())
				}
				reads := f.acls.collectionACLReads()
				switch {
				case selection.needsInherited && reads == 0:
					t.Errorf("answered %s without reading the inherited ACL; batches: %v", selection.name, f.acls.batches)
				case !selection.needsInherited && reads != 0:
					t.Errorf("read the inherited ACL %d times for %s, which does not carry it; batches: %v", reads, selection.name, f.acls.batches)
				}
			})
		}
	}
}

const inheritedACLGoldenPath = "testdata/propfind_inherited_acl_golden.json"

// Each selection is answered exactly as before the inherited ACL read was
// gated on it: the multistatus of every mode, for the owner and for a sharee
// whose own decisions read the collection's ACL, matches the one recorded
// before. CALCARD_UPDATE_GOLDEN=1 records the current answers instead.
func TestPropfindInheritedACLAnswersMatchGolden(t *testing.T) {
	users := []struct {
		name string
		user *store.User
	}{{"owner", roundTripOwner}, {"sharee", roundTripSharee}}
	got := map[string]string{}
	for _, user := range users {
		for _, target := range inheritedACLTargets {
			for _, selection := range inheritedACLSelections {
				f := newRoundTripFixture()
				rr := serveDirectAs(f.h, user.user, "PROPFIND", target.target, target.depth, selection.body)
				if rr.Code != http.StatusMultiStatus {
					t.Fatalf("%s %s %s: status = %d, want 207; body: %s", user.name, target.name, selection.name, rr.Code, rr.Body.String())
				}
				got[user.name+"/"+target.name+"/"+selection.name] = rr.Body.String()
			}
		}
	}

	if os.Getenv("CALCARD_UPDATE_GOLDEN") == "1" {
		var encoded bytes.Buffer
		encoder := json.NewEncoder(&encoded)
		encoder.SetEscapeHTML(false)
		encoder.SetIndent("", "  ")
		if err := encoder.Encode(got); err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(inheritedACLGoldenPath), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(inheritedACLGoldenPath, encoded.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(inheritedACLGoldenPath)
	if err != nil {
		t.Fatal(err)
	}
	var want map[string]string
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if len(want) != len(got) {
		t.Errorf("golden holds %d answers, the test produced %d", len(want), len(got))
	}
	for name, body := range got {
		if body != want[name] {
			t.Errorf("%s answered\n%s\nwant\n%s", name, body, want[name])
		}
	}
}
