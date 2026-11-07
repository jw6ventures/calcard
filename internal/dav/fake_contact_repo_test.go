package dav

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

type fakeContactRepo struct {
	contacts map[string]*store.Contact
	// tombstones holds the removals ListChangesAfter merges into the change
	// stream, as the store reads deleted_resources beside the member rows.
	tombstones *fakeDeletedResourceRepo
	// listChangesErr fails every ListChangesAfter call when set.
	listChangesErr error
	// listPageErr fails every ListForBookPageAfter call when set.
	listPageErr error
	// listByResourceNamesErr fails every ListByResourceNames call when set.
	listByResourceNamesErr   error
	deleted                  []string
	copyErr                  error
	moveErr                  error
	upsertErr                error
	getByUIDErr              error
	getByUIDErrKey           string
	getByResourceNameErr     error
	getByResourceNameErrKey  string
	resourceLookupCount      int
	batchResourceLookupCount int
	pageLookupCount          int
	birthdayLookupCount      int
	birthdayLimit            int
	birthdayErr              error
	overwriteMoveDeletedRepo *fakeDeletedResourceRepo
}

func (f *fakeContactRepo) key(bookID int64, uid string) string {
	return fmt.Sprintf("%d:%s", bookID, uid)
}

func (f *fakeContactRepo) Upsert(ctx context.Context, contact store.Contact) (*store.Contact, error) {
	if f.upsertErr != nil {
		return nil, f.upsertErr
	}
	if f.contacts == nil {
		f.contacts = map[string]*store.Contact{}
	}
	if contact.ResourceName == "" {
		contact.ResourceName = contact.UID
	}
	copy := contact
	f.contacts[f.key(contact.AddressBookID, contact.UID)] = &copy
	return &copy, nil
}

func (f *fakeContactRepo) DeleteByUID(ctx context.Context, addressBookID int64, uid string) error {
	f.deleted = append(f.deleted, f.key(addressBookID, uid))
	delete(f.contacts, f.key(addressBookID, uid))
	return nil
}

func (f *fakeContactRepo) GetByUID(ctx context.Context, addressBookID int64, uid string) (*store.Contact, error) {
	if f.getByUIDErr != nil && (f.getByUIDErrKey == "" || f.getByUIDErrKey == f.key(addressBookID, uid)) {
		return nil, f.getByUIDErr
	}
	if c, ok := f.contacts[f.key(addressBookID, uid)]; ok {
		copy := *c
		return &copy, nil
	}
	return nil, nil
}

func (f *fakeContactRepo) ListForBook(ctx context.Context, addressBookID int64) ([]store.Contact, error) {
	var result []store.Contact
	for _, c := range f.contacts {
		if c.AddressBookID != addressBookID {
			continue
		}
		copy := *c
		result = append(result, copy)
	}
	return result, nil
}

func (f *fakeContactRepo) ListForBookFiltered(ctx context.Context, addressBookID int64, _ store.ContactFilter) ([]store.Contact, error) {
	return f.ListForBook(ctx, addressBookID)
}

func (f *fakeContactRepo) ListForBookPaginated(ctx context.Context, addressBookID int64, limit, offset int) (*store.PaginatedResult[store.Contact], error) {
	contacts, _ := f.ListForBook(ctx, addressBookID)
	return &store.PaginatedResult[store.Contact]{
		Items:      contacts,
		TotalCount: len(contacts),
		Limit:      limit,
		Offset:     offset,
	}, nil
}

func (f *fakeContactRepo) ListByUIDs(ctx context.Context, addressBookID int64, uids []string) ([]store.Contact, error) {
	uidSet := make(map[string]struct{}, len(uids))
	for _, uid := range uids {
		uidSet[uid] = struct{}{}
	}
	var result []store.Contact
	for _, c := range f.contacts {
		if c.AddressBookID != addressBookID {
			continue
		}
		if _, ok := uidSet[c.UID]; ok {
			result = append(result, *c)
		}
	}
	return result, nil
}

func (f *fakeContactRepo) ListChangesAfter(ctx context.Context, addressBookID int64, after store.SyncCursor, removals bool, limit int) (store.SyncChanges[store.Contact], error) {
	if f.listChangesErr != nil {
		return store.SyncChanges[store.Contact]{}, f.listChangesErr
	}
	var members []store.Contact
	for _, c := range f.contacts {
		if c.AddressBookID == addressBookID {
			members = append(members, *c)
		}
	}
	var tombstones []store.DeletedResource
	if removals {
		tombstones = f.tombstones.collectionTombstones("contact", addressBookID)
	}
	return fakeChangesAfter(members, func(c store.Contact) time.Time { return c.LastModified }, func(c store.Contact) int64 { return c.ID }, contactResourceName, tombstones, after, limit), nil
}

func (f *fakeContactRepo) ListRecentByUser(ctx context.Context, userID int64, limit int) ([]store.Contact, error) {
	return nil, nil
}

func (f *fakeContactRepo) MaxLastModified(ctx context.Context, addressBookID int64) (time.Time, error) {
	var max time.Time
	for _, c := range f.contacts {
		if c.AddressBookID != addressBookID {
			continue
		}
		if c.LastModified.After(max) {
			max = c.LastModified
		}
	}
	return max, nil
}

func (f *fakeContactRepo) ListWithBirthdaysByUserLimit(ctx context.Context, userID int64, limit int) ([]store.Contact, error) {
	f.birthdayLookupCount++
	f.birthdayLimit = limit
	if f.birthdayErr != nil {
		return nil, f.birthdayErr
	}
	var all []store.Contact
	for _, c := range f.contacts {
		if c.Birthday != nil {
			all = append(all, *c)
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i].ID < all[j].ID })
	return truncateToLimit(all, limit), nil
}

// truncateToLimit mirrors what every paged repository in internal/store does
// with limit: a non-positive one reads nothing, which is the guard each
// PostgreSQL implementation opens with. A fake reading it as "no limit" instead
// would answer in full where storage answers with nothing, and hide a caller
// that computed the limit wrongly.
func truncateToLimit[T any](rows []T, limit int) []T {
	if limit <= 0 {
		return nil
	}
	if len(rows) > limit {
		return rows[:limit]
	}
	return rows
}

func (f *fakeContactRepo) GetByResourceName(ctx context.Context, addressBookID int64, resourceName string) (*store.Contact, error) {
	f.resourceLookupCount++
	if f.getByResourceNameErr != nil && (f.getByResourceNameErrKey == "" || f.getByResourceNameErrKey == f.key(addressBookID, resourceName)) {
		return nil, f.getByResourceNameErr
	}
	for _, c := range f.contacts {
		if c.AddressBookID != addressBookID {
			continue
		}
		name := c.ResourceName
		if name == "" {
			name = c.UID
		}
		if name == resourceName {
			copy := *c
			return &copy, nil
		}
	}
	return nil, nil
}

func (f *fakeContactRepo) ListByResourceNames(ctx context.Context, addressBookID int64, resourceNames []string) ([]store.Contact, error) {
	f.batchResourceLookupCount++
	if f.listByResourceNamesErr != nil {
		return nil, f.listByResourceNamesErr
	}
	wanted := make(map[string]struct{}, len(resourceNames))
	for _, name := range resourceNames {
		wanted[name] = struct{}{}
	}
	var result []store.Contact
	for _, c := range f.contacts {
		if c.AddressBookID != addressBookID {
			continue
		}
		name := c.ResourceName
		if name == "" {
			name = c.UID
		}
		if _, ok := wanted[name]; ok {
			result = append(result, *c)
		}
	}
	return result, nil
}

func (f *fakeContactRepo) CopyToAddressBook(ctx context.Context, fromAddressBookID, toAddressBookID int64, uid, destResourceName, newETag string) (*store.Contact, error) {
	if f.copyErr != nil {
		return nil, f.copyErr
	}
	src, ok := f.contacts[f.key(fromAddressBookID, uid)]
	if !ok {
		return nil, nil
	}
	copy := *src
	copy.AddressBookID = toAddressBookID
	if destResourceName != "" {
		copy.ResourceName = destResourceName
	}
	for key, existing := range f.contacts {
		if existing.AddressBookID != toAddressBookID || existing.UID == copy.UID {
			continue
		}
		name := existing.ResourceName
		if name == "" {
			name = existing.UID
		}
		if name == copy.ResourceName {
			delete(f.contacts, key)
		}
	}
	copy.ETag = newETag
	f.contacts[f.key(toAddressBookID, copy.UID)] = &copy
	return &copy, nil
}

func (f *fakeContactRepo) MoveToAddressBook(ctx context.Context, fromAddressBookID, toAddressBookID int64, uid, destResourceName string) error {
	if f.moveErr != nil {
		return f.moveErr
	}
	oldKey := f.key(fromAddressBookID, uid)
	contact, ok := f.contacts[oldKey]
	if !ok {
		return nil
	}
	delete(f.contacts, oldKey)
	contact.AddressBookID = toAddressBookID
	if destResourceName != "" {
		contact.ResourceName = destResourceName
	}
	for key, existing := range f.contacts {
		if existing.AddressBookID != toAddressBookID || existing.UID == contact.UID {
			continue
		}
		name := existing.ResourceName
		if name == "" {
			name = existing.UID
		}
		if name == contact.ResourceName {
			if f.overwriteMoveDeletedRepo != nil {
				f.overwriteMoveDeletedRepo.deleted = append(f.overwriteMoveDeletedRepo.deleted, store.DeletedResource{
					ResourceType: "contact",
					CollectionID: toAddressBookID,
					UID:          existing.UID,
					ResourceName: name,
					DeletedAt:    time.Now(),
				})
			}
			delete(f.contacts, key)
		}
	}
	newKey := f.key(toAddressBookID, uid)
	f.contacts[newKey] = contact
	return nil
}
