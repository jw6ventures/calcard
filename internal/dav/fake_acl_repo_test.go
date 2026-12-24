package dav

import (
	"context"
	"slices"
	"strings"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

type fakeACLRepo struct {
	entries              []store.ACLEntry
	listByResourceErr    error
	listByPrincipalErr   error
	listByResourceCalls  int
	listByPrincipalCalls int
	listByResourcesCalls int
	listScopedACLCalls   int
	moveResourcePathHook func(fromPath, toPath string)
	moveResourcePathErr  error
	// lastID is the highest id SetACL has assigned, so an id is never reused
	// as a sequence never reissues one.
	lastID int64
}

// SetACL replaces the entries at resourcePath as the store does: the old
// entries are deleted and the replacements inserted as new rows, each with a
// fresh id, whatever id the caller's copies carried.
func (f *fakeACLRepo) SetACL(ctx context.Context, resourcePath string, entries []store.ACLEntry) error {
	filtered := make([]store.ACLEntry, 0, len(f.entries))
	maxID := f.lastID
	for _, entry := range f.entries {
		maxID = max(maxID, entry.ID)
		if entry.ResourcePath != resourcePath {
			filtered = append(filtered, entry)
		}
	}
	for _, entry := range entries {
		maxID++
		entry.ID = maxID
		entry.ResourcePath = resourcePath
		filtered = append(filtered, entry)
	}
	f.entries = filtered
	f.lastID = maxID
	return nil
}

func (f *fakeACLRepo) ListByResource(ctx context.Context, resourcePath string) ([]store.ACLEntry, error) {
	f.listByResourceCalls++
	if f.listByResourceErr != nil {
		return nil, f.listByResourceErr
	}
	var result []store.ACLEntry
	for _, entry := range f.entries {
		if entry.ResourcePath == resourcePath {
			result = append(result, entry)
		}
	}
	return result, nil
}

func (f *fakeACLRepo) UpdateACL(ctx context.Context, resourcePath string, mutate func([]store.ACLEntry) ([]store.ACLEntry, error)) error {
	current, err := f.ListByResource(ctx, resourcePath)
	if err != nil {
		return err
	}
	next, err := mutate(current)
	if err != nil {
		return err
	}
	return f.SetACL(ctx, resourcePath, next)
}

// RevokePrincipalGrants mirrors the repository contract: drop the
// principal's grants of collectionPrivileges on the collection and every grant
// on a resource beneath it, keeping denies.
func (f *fakeACLRepo) RevokePrincipalGrants(_ context.Context, collectionPath, principalHref string, collectionPrivileges []string) error {
	kept := f.entries[:0:0]
	for _, entry := range f.entries {
		if !entry.IsGrant || acl.NormalizePrincipalHref(entry.PrincipalHref) != acl.NormalizePrincipalHref(principalHref) {
			kept = append(kept, entry)
			continue
		}
		if entry.ResourcePath == collectionPath && slices.Contains(collectionPrivileges, entry.Privilege) {
			continue
		}
		if strings.HasPrefix(entry.ResourcePath, collectionPath+"/") {
			continue
		}
		kept = append(kept, entry)
	}
	f.entries = kept
	return nil
}

func (f *fakeACLRepo) ListByPrincipals(ctx context.Context, principalHrefs []string) ([]store.ACLEntry, error) {
	var result []store.ACLEntry
	for _, principalHref := range principalHrefs {
		entries, err := f.ListByPrincipal(ctx, principalHref)
		if err != nil {
			return nil, err
		}
		result = append(result, entries...)
	}
	return result, nil
}

func (f *fakeACLRepo) ListByPrincipal(ctx context.Context, principalHref string) ([]store.ACLEntry, error) {
	f.listByPrincipalCalls++
	if f.listByPrincipalErr != nil {
		return nil, f.listByPrincipalErr
	}
	var result []store.ACLEntry
	for _, entry := range f.entries {
		if entry.PrincipalHref == principalHref {
			result = append(result, entry)
		}
	}
	return result, nil
}

func (f *fakeACLRepo) Delete(ctx context.Context, resourcePath string) error {
	filtered := f.entries[:0]
	for _, entry := range f.entries {
		if entry.ResourcePath != resourcePath {
			filtered = append(filtered, entry)
		}
	}
	f.entries = filtered
	return nil
}

func (f *fakeACLRepo) MoveResourcePath(ctx context.Context, fromPath, toPath string) error {
	if f.moveResourcePathHook != nil {
		f.moveResourcePathHook(fromPath, toPath)
	}
	if f.moveResourcePathErr != nil {
		return f.moveResourcePathErr
	}
	filtered := f.entries[:0]
	for _, entry := range f.entries {
		if entry.ResourcePath != toPath {
			filtered = append(filtered, entry)
		}
	}
	f.entries = filtered
	for i := range f.entries {
		if f.entries[i].ResourcePath == fromPath {
			f.entries[i].ResourcePath = toPath
		}
	}
	return nil
}

func (f *fakeACLRepo) ListByResources(_ context.Context, paths []string) ([]store.ACLEntry, error) {
	f.listByResourcesCalls++
	if f.listByResourceErr != nil {
		return nil, f.listByResourceErr
	}
	return davTestBatchEntries(f.entries, paths, nil), nil
}

func (f *fakeACLRepo) ListByLeadingResources(ctx context.Context, paths []string, maxEntries int) (store.LeadingACLEntries, error) {
	return leadingACLEntries(ctx, f.ListByResources, paths, maxEntries)
}

func (f *fakeACLRepo) ListByResourcesAndPrincipals(_ context.Context, paths, principals []string) ([]store.ACLEntry, error) {
	f.listScopedACLCalls++
	if f.listByPrincipalErr != nil {
		return nil, f.listByPrincipalErr
	}
	return davTestBatchEntries(f.entries, paths, principals), nil
}

func davTestBatchEntries(entries []store.ACLEntry, paths, principals []string) []store.ACLEntry {
	pathSet := make(map[string]bool, len(paths))
	for _, value := range paths {
		pathSet[value] = true
	}
	principalSet := make(map[string]bool, len(principals))
	for _, value := range principals {
		principalSet[value] = true
	}
	var result []store.ACLEntry
	for _, entry := range entries {
		if !pathSet[entry.ResourcePath] || (len(principalSet) != 0 && !principalSet[entry.PrincipalHref]) {
			continue
		}
		result = append(result, entry)
	}
	return result
}

// leadingACLEntries answers ListByLeadingResources from list, the
// ListByResources of the fake or wrapper it is a method of.
func leadingACLEntries(ctx context.Context, list func(context.Context, []string) ([]store.ACLEntry, error), paths []string, maxEntries int) (store.LeadingACLEntries, error) {
	entries, err := list(ctx, paths)
	if err != nil {
		return store.LeadingACLEntries{}, err
	}
	byPath := groupACLEntriesByPath(entries, len(paths))
	var leading store.LeadingACLEntries
	for i, resourcePath := range paths {
		if i > 0 && len(leading.Entries)+len(byPath[resourcePath]) > maxEntries {
			break
		}
		leading.Entries = append(leading.Entries, byPath[resourcePath]...)
		leading.Read++
	}
	return leading, nil
}
