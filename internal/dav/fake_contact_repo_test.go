package dav

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strings"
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
	// ReadBodies call when set.
	listByResourceNamesErr error
	// listByUIDsErr fails every ListMetadataByUIDs call when set.
	listByUIDsErr error
	// metadataLookupCount counts the reads that return contacts without their
	// bodies: ListMetadataForBookPageAfter, ListMetadataByResourceNames and
	// ListChangesAfter.
	metadataLookupCount int
	// termPageLookupCount counts the ListMetadataForBookPageAfterWithTerms
	// calls, which metadataLookupCount and pageLookupCount count too.
	termPageLookupCount int
	// termRowsJudged counts the contacts whose bodies the
	// ListMetadataForBookPageAfterWithTerms calls tested for a term.
	termRowsJudged int
	// bodyPageLookupCount counts the ListForBookPageAfter calls, whose page
	// carries every contact's body; pageLookupCount counts them beside the
	// ListMetadataForBookPageAfter calls.
	bodyPageLookupCount int
	// bodyBatchBytes records, per ReadBodies call, the octets of the
	// bodies it returned; batchResourceLookupCount counts the calls.
	bodyBatchBytes          []int
	deleted                 []string
	copyErr                 error
	moveErr                 error
	upsertErr               error
	getByUIDErr             error
	getByUIDErrKey          string
	getByResourceNameErr    error
	getByResourceNameErrKey string
	resourceLookupCount     int
	// resourceLookupSequence, while not empty, answers GetByResourceName in
	// order in place of the stored contacts.
	resourceLookupSequence   []*store.Contact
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

func (f *fakeContactRepo) ListMetadataByUIDs(ctx context.Context, addressBookID int64, uids []string) ([]store.Contact, error) {
	if f.listByUIDsErr != nil {
		return nil, f.listByUIDsErr
	}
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
	return fakeContactMetadata(result), nil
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

// GetBirthdayContact reads the contact as ListWithBirthdaysByUserLimit lists
// it. The fake knows no book owners, so it leaves ownership unchecked.
func (f *fakeContactRepo) GetBirthdayContact(ctx context.Context, userID, addressBookID int64, uid string) (*store.Contact, error) {
	c, err := f.GetByUID(ctx, addressBookID, uid)
	if err != nil || c == nil || c.Birthday == nil {
		return nil, err
	}
	c.RawVCard = ""
	return c, nil
}

func (f *fakeContactRepo) GetByResourceName(ctx context.Context, addressBookID int64, resourceName string) (*store.Contact, error) {
	f.resourceLookupCount++
	if contact, ok := nextScriptedLookup(&f.resourceLookupSequence); ok {
		return contact, nil
	}
	if err := scriptedLookupErr(f.getByResourceNameErr, f.getByResourceNameErrKey, f.key(addressBookID, resourceName)); err != nil {
		return nil, err
	}
	return fakeContactFields.byName(f.contacts, addressBookID, resourceName), nil
}

func (f *fakeContactRepo) ReadBodies(ctx context.Context, addressBookID int64, ids []int64, maxBytes int) (store.MemberBodies[store.Contact], error) {
	f.batchResourceLookupCount++
	if f.listByResourceNamesErr != nil {
		return store.MemberBodies[store.Contact]{}, f.listByResourceNamesErr
	}
	bodies, size := fakeContactFields.readBodies(f.contacts, addressBookID, ids, maxBytes)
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

func (f *fakeContactRepo) ListMetadataForBookPageAfterWithTerms(ctx context.Context, bookID, afterID int64, limit int, terms []string) ([]store.ContactTermRow, error) {
	f.metadataLookupCount++
	f.termPageLookupCount++
	contacts, err := f.pageAfter(ctx, bookID, afterID, limit)
	if err != nil {
		return nil, err
	}
	f.termRowsJudged += len(contacts)
	rows := make([]store.ContactTermRow, len(contacts))
	for i := range contacts {
		rows[i].MayHoldTerm = fakeBodyHoldsTerm(contacts[i].RawVCard, terms)
	}
	for i, contact := range fakeContactMetadata(contacts) {
		rows[i].Contact = contact
	}
	return rows, nil
}

var fakeFoldBreak = regexp.MustCompile("\n[ \t]")

// fakeEscape is a backslash and the character it escapes, which is no line
// break.
var fakeEscape = regexp.MustCompile(`\\([^\n])`)

// fakeBodyHoldsTerm is the store's term match: the body, with CRLF and a bare
// CR read as LF, each LF followed by a space or tab dropped with it, and its
// ASCII letters lowercased, contains one of terms lowercased the same way,
// as it is or, if it holds a backslash, with its escapes undone. In the latter
// form a line break is spelled n, and a term's last backslash is not looked
// for.
func fakeBodyHoldsTerm(body string, terms []string) bool {
	body = strings.ReplaceAll(strings.ReplaceAll(body, "\r\n", "\n"), "\r", "\n")
	body = fakeASCIILower(fakeFoldBreak.ReplaceAllString(body, ""))
	escaped := strings.Contains(body, `\`)
	unescaped := fakeEscape.ReplaceAllString(body, "$1")
	for _, term := range terms {
		term = fakeASCIILower(term)
		if strings.Contains(body, term) {
			return true
		}
		if !escaped {
			continue
		}
		term = strings.ReplaceAll(strings.TrimSuffix(term, `\`), "\n", "n")
		if term != "" && strings.Contains(unescaped, term) {
			return true
		}
	}
	return false
}

func fakeASCIILower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + ('a' - 'A')
		}
	}
	return string(b)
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
