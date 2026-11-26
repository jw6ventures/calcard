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
	// listPageErr fails every ListForBookPageAfter and
	// ListMetadataForBookPageAfter call when set.
	listPageErr error
	// listByResourceNamesErr fails every ListMetadataByResourceNames and
	// ReadBoundBodies call when set.
	listByResourceNamesErr error
	// metadataLookupCount counts the reads that return contacts without their
	// bodies: ListMetadataForBookPageAfter, ListMetadataByResourceNames and
	// ListChangesAfter.
	metadataLookupCount int
	// bodyPageLookupCount counts the ListForBookPageAfter calls, whose page
	// carries every contact's body; pageLookupCount counts them beside the
	// ListMetadataForBookPageAfter calls.
	bodyPageLookupCount int
	// bodyBatchBytes records, per ReadBoundBodies call, the octets of the
	// bodies it returned; batchResourceLookupCount counts the calls.
	bodyBatchBytes []int
	// beforeBodyRead, when set, runs at the start of every ReadBoundBodies
	// call: a test changes the address book there, between a report's
	// metadata read and its body read.
	beforeBodyRead func()
	// acl, when set, is the ACL repository a body read binds each ref's ACL
	// fingerprint against, as the store binds it to acl_entries.
	acl                      *fakeACLRepo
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
	if err := scriptedLookupErr(f.getByUIDErr, f.getByUIDErrKey, f.key(addressBookID, uid)); err != nil {
		return nil, err
	}
	if c, ok := f.contacts[f.key(addressBookID, uid)]; ok {
		copy := *c
		return &copy, nil
	}
	return nil, nil
}

func (f *fakeContactRepo) ListForBook(ctx context.Context, addressBookID int64) ([]store.Contact, error) {
	return fakeContactFields.inCollection(f.contacts, addressBookID), nil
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
	f.metadataLookupCount++
	if f.listChangesErr != nil {
		return store.SyncChanges[store.Contact]{}, f.listChangesErr
	}
	members := fakeContactMetadata(fakeContactFields.inCollection(f.contacts, addressBookID))
	var tombstones []store.DeletedResource
	if removals {
		tombstones = f.tombstones.collectionTombstones("contact", addressBookID)
	}
	return fakeContactFields.changesAfter(members, tombstones, after, limit), nil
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
	// The store reads the set without the stored cards; so does the fake.
	var all []store.Contact
	for _, c := range f.contacts {
		if c.Birthday != nil {
			row := *c
			row.RawVCard = ""
			all = append(all, row)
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
	if err := scriptedLookupErr(f.getByResourceNameErr, f.getByResourceNameErrKey, f.key(addressBookID, resourceName)); err != nil {
		return nil, err
	}
	return fakeContactFields.byName(f.contacts, addressBookID, resourceName), nil
}

func (f *fakeContactRepo) ReadBoundBodies(ctx context.Context, addressBookID int64, collectionACLPath string, refs []store.MemberBodyRef, maxBytes int) (store.MemberBodies[store.Contact], error) {
	f.batchResourceLookupCount++
	if f.beforeBodyRead != nil {
		f.beforeBodyRead()
	}
	if f.listByResourceNamesErr != nil {
		return store.MemberBodies[store.Contact]{}, f.listByResourceNamesErr
	}
	bodies, size := fakeContactFields.boundBodies(f.contacts, addressBookID, collectionACLPath, refs, maxBytes, f.acl)
	f.bodyBatchBytes = append(f.bodyBatchBytes, size)
	return bodies, nil
}

func (f *fakeContactRepo) ListMetadataByResourceNames(ctx context.Context, addressBookID int64, resourceNames []string) ([]store.Contact, error) {
	f.metadataLookupCount++
	if f.listByResourceNamesErr != nil {
		return nil, f.listByResourceNamesErr
	}
	return fakeContactMetadata(fakeContactFields.byNames(f.contacts, addressBookID, resourceNames)), nil
}

// fakeContactMetadata reads contacts as the store's metadata reads return
// them: no body or derived columns, and the body's size in BodySize.
func fakeContactMetadata(contacts []store.Contact) []store.Contact {
	for i := range contacts {
		contacts[i].BodySize = len(contacts[i].RawVCard)
		contacts[i].RawVCard = ""
		contacts[i].DisplayName, contacts[i].PrimaryEmail, contacts[i].Birthday = nil, nil, nil
	}
	return contacts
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
	fakeContactFields.evict(f.contacts, toAddressBookID, copy.UID, copy.ResourceName)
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
	f.evictForMove(toAddressBookID, contact.UID, contact.ResourceName)
	f.contacts[f.key(toAddressBookID, uid)] = contact
	return nil
}

// evictForMove removes the members of an address book a MOVE overwrites,
// recording the tombstone the store writes for each.
func (f *fakeContactRepo) evictForMove(addressBookID int64, movedUID, name string) {
	for _, existing := range fakeContactFields.evict(f.contacts, addressBookID, movedUID, name) {
		f.overwriteMoveDeletedRepo.recordRemoval(store.DeletedResource{
			ResourceType: "contact",
			CollectionID: addressBookID,
			UID:          existing.UID,
			ResourceName: contactResourceName(existing),
			DeletedAt:    time.Now(),
		})
	}
}

func (f *fakeContactRepo) ListForBookPageAfter(ctx context.Context, bookID, afterID int64, limit int) ([]store.Contact, error) {
	f.bodyPageLookupCount++
	return f.pageAfter(ctx, bookID, afterID, limit)
}

func (f *fakeContactRepo) ListMetadataForBookPageAfter(ctx context.Context, bookID, afterID int64, limit int) ([]store.Contact, error) {
	f.metadataLookupCount++
	contacts, err := f.pageAfter(ctx, bookID, afterID, limit)
	return fakeContactMetadata(contacts), err
}

func (f *fakeContactRepo) pageAfter(ctx context.Context, bookID, afterID int64, limit int) ([]store.Contact, error) {
	f.pageLookupCount++
	if f.listPageErr != nil {
		return nil, f.listPageErr
	}
	contacts, err := f.ListForBook(ctx, bookID)
	if err != nil {
		return nil, err
	}
	sort.Slice(contacts, func(i, j int) bool {
		if contacts[i].ID != contacts[j].ID {
			return contacts[i].ID < contacts[j].ID
		}
		return contactResourceName(contacts[i]) < contactResourceName(contacts[j])
	})
	var result []store.Contact
	for i := range contacts {
		if contacts[i].ID == 0 {
			contacts[i].ID = int64(i + 1)
		}
		if contacts[i].ID <= afterID {
			continue
		}
		result = append(result, contacts[i])
		if len(result) == limit {
			break
		}
	}
	return result, nil
}
