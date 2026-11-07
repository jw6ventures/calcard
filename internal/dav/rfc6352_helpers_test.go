package dav

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/store"
)

func newAddressBookPutRequest(path string, body io.Reader) *http.Request {
	req := httptest.NewRequest(http.MethodPut, path, body)
	req.Header.Set("Content-Type", "text/vcard")
	return req
}

func buildVCard(version string, lines ...string) string {
	var b strings.Builder
	b.WriteString("BEGIN:VCARD\r\n")
	b.WriteString("VERSION:")
	b.WriteString(version)
	b.WriteString("\r\n")
	for _, line := range lines {
		b.WriteString(line)
		b.WriteString("\r\n")
	}
	b.WriteString("END:VCARD\r\n")
	return b.String()
}

type fakeLockRepo struct {
	locks                map[string]*store.Lock
	listByResourcesErr   error
	listByResourcesCalls int
	getByTokenCalls      int
	getByTokenErr        error
	moveResourcePathErr  error
	refreshErr           error
	// calls counts every call to any of the repository's methods.
	calls int
}

func (f *fakeLockRepo) Create(ctx context.Context, lock store.Lock) (*store.Lock, error) {
	f.calls++
	if f.locks == nil {
		f.locks = map[string]*store.Lock{}
	}
	// Simulate conflict checking (mirrors postgres lockRepo.Create behavior).
	now := time.Now()
	for _, existing := range f.locks {
		if existing.ResourcePath != lock.ResourcePath {
			if existing.Depth != "infinity" || !containsPath(lock.ResourcePath, existing.ResourcePath) {
				if lock.Depth != "infinity" || !containsPath(existing.ResourcePath, lock.ResourcePath) {
					continue
				}
			}
		}
		if existing.ExpiresAt.Before(now) {
			continue
		}
		if existing.LockScope == "exclusive" || lock.LockScope == "exclusive" {
			return nil, store.ErrLockConflict
		}
	}
	copy := lock
	f.locks[lock.Token] = &copy
	return &copy, nil
}

func (f *fakeLockRepo) GetByToken(ctx context.Context, token string) (*store.Lock, error) {
	f.calls++
	f.getByTokenCalls++
	if f.getByTokenErr != nil {
		return nil, f.getByTokenErr
	}
	if lock, ok := f.locks[token]; ok {
		copy := *lock
		return &copy, nil
	}
	return nil, nil
}

func (f *fakeLockRepo) ListByResource(ctx context.Context, resourcePath string) ([]store.Lock, error) {
	f.calls++
	var result []store.Lock
	for _, lock := range f.locks {
		if lock.ResourcePath == resourcePath {
			result = append(result, *lock)
		}
	}
	return result, nil
}

func (f *fakeLockRepo) ListByResources(ctx context.Context, paths []string) ([]store.Lock, error) {
	f.calls++
	f.listByResourcesCalls++
	if f.listByResourcesErr != nil {
		return nil, f.listByResourcesErr
	}
	pathSet := make(map[string]struct{}, len(paths))
	for _, p := range paths {
		pathSet[p] = struct{}{}
	}
	var result []store.Lock
	for _, lock := range f.locks {
		if _, ok := pathSet[lock.ResourcePath]; ok {
			result = append(result, *lock)
		}
	}
	return result, nil
}

func containsPath(path, parent string) bool {
	if path == parent {
		return true
	}
	parent = strings.TrimSuffix(parent, "/")
	if parent == "" {
		return false
	}
	return strings.HasPrefix(path, parent+"/")
}

func (f *fakeLockRepo) ListByResourcePrefix(ctx context.Context, prefix string) ([]store.Lock, error) {
	f.calls++
	var result []store.Lock
	for _, lock := range f.locks {
		if strings.HasPrefix(lock.ResourcePath, prefix) {
			result = append(result, *lock)
		}
	}
	return result, nil
}

func (f *fakeLockRepo) MoveResourcePath(ctx context.Context, fromPath, toPath string) error {
	f.calls++
	if f.moveResourcePathErr != nil {
		return f.moveResourcePathErr
	}
	for token, lock := range f.locks {
		if lock.ResourcePath == toPath {
			delete(f.locks, token)
		}
	}
	for _, lock := range f.locks {
		if lock.ResourcePath == fromPath {
			lock.ResourcePath = toPath
		}
	}
	return nil
}

func (f *fakeLockRepo) DeleteByResourcePath(ctx context.Context, resourcePath string) error {
	f.calls++
	for token, lock := range f.locks {
		if lock.ResourcePath == resourcePath {
			delete(f.locks, token)
		}
	}
	return nil
}

func (f *fakeLockRepo) Delete(ctx context.Context, token string) error {
	f.calls++
	delete(f.locks, token)
	return nil
}

func (f *fakeLockRepo) DeleteExpired(ctx context.Context) (int64, error) {
	f.calls++
	return 0, nil
}

func (f *fakeLockRepo) Refresh(ctx context.Context, token string, newTimeout int, newExpiry time.Time) (*store.Lock, error) {
	f.calls++
	if f.refreshErr != nil {
		return nil, f.refreshErr
	}
	lock, ok := f.locks[token]
	if !ok {
		return nil, store.ErrNotFound
	}
	lock.TimeoutSeconds = newTimeout
	lock.ExpiresAt = newExpiry
	copy := *lock
	return &copy, nil
}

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
}

func (f *fakeACLRepo) SetACL(ctx context.Context, resourcePath string, entries []store.ACLEntry) error {
	filtered := make([]store.ACLEntry, 0, len(f.entries))
	for _, entry := range f.entries {
		if entry.ResourcePath != resourcePath {
			filtered = append(filtered, entry)
		}
	}
	for _, entry := range entries {
		entry.ResourcePath = resourcePath
		filtered = append(filtered, entry)
	}
	f.entries = filtered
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

func assertCardDAVErrorBody(t *testing.T, body, expected string) {
	t.Helper()
	if !strings.Contains(body, expected) {
		t.Errorf("Expected CardDAV error body to include %q, got: %s", expected, body)
	}
}

func assertCardDAVPreconditionStatus(t *testing.T, rr *httptest.ResponseRecorder, expectedStatus int, expectedPrecondition string) {
	t.Helper()
	if rr.Code != expectedStatus {
		t.Fatalf("expected status %d with %s precondition, got %d: %s", expectedStatus, expectedPrecondition, rr.Code, rr.Body.String())
	}
	assertCardDAVErrorBody(t, rr.Body.String(), expectedPrecondition)
}

// propstatHasStatus and extractPropInt probe response XML with regular
// expressions and match element names without their namespaces; the
// namespace-aware helpers in dav_xml_assert_test.go do not.
func propstatHasStatus(body, prop string, statusCode int) bool {
	pattern := fmt.Sprintf(`(?s)<[^>]*propstat[^>]*>.*?<[^>]*%s[^>]*>.*?<[^>]*status[^>]*>HTTP/1.1 %d`,
		regexp.QuoteMeta(prop), statusCode)
	re := regexp.MustCompile(pattern)
	return re.MatchString(body)
}

func extractPropInt(body, prop string) (int, bool) {
	pattern := fmt.Sprintf(`(?s)<[^>]*%s[^>]*>\s*([0-9]+)\s*<`, regexp.QuoteMeta(prop))
	re := regexp.MustCompile(pattern)
	match := re.FindStringSubmatch(body)
	if len(match) < 2 {
		return 0, false
	}
	value, err := strconv.Atoi(match[1])
	if err != nil {
		return 0, false
	}
	return value, true
}
