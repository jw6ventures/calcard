package contacts

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/testutil/pgtest"
)

// defaultHTTPWriteTimeout is the default of APP_HTTP_WRITE_TIMEOUT in
// internal/config, which an import request has to finish inside to be answered.
const defaultHTTPWriteTimeout = 15 * time.Second

func importFixture(t *testing.T) (*store.Store, *store.User, *store.AddressBook) {
	t.Helper()
	database := newContactsPostgresStore(t)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "import-batch", "import-batch@example.test", "Import", "Batch")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Import"})
	if err != nil {
		t.Fatalf("create address book: %v", err)
	}
	return database, user, book
}

func threeLineCards(n int) string {
	var file strings.Builder
	for i := range n {
		fmt.Fprintf(&file, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:card-%05d\r\nFN:Card %d\r\nEND:VCARD\r\n", i, i)
	}
	return file.String()
}

func TestPostgres_ImportOfTwoThousandCardsFitsTheWriteTimeout(t *testing.T) {
	database, user, book := importFixture(t)
	const cards = 2000
	start := time.Now()
	result, err := NewService(database).ImportVCards(t.Context(), user, book.ID, threeLineCards(cards))
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("ImportVCards: %v", err)
	}
	t.Logf("imported %d cards in %s (%s per card)", result.Imported, elapsed, elapsed/cards)
	if result.Imported != cards || len(result.Skipped) != 0 {
		t.Fatalf("result = %d imported, %d skipped, want all %d imported", result.Imported, len(result.Skipped), cards)
	}
	// The race detector multiplies every run, so only the result is checked there.
	if !raceDetectorEnabled && elapsed > defaultHTTPWriteTimeout {
		t.Fatalf("import took %s, past the %s default write timeout", elapsed, defaultHTTPWriteTimeout)
	}
	listed, err := database.Contacts.ListForBookPaginated(t.Context(), book.ID, 1, 0)
	if err != nil || listed.TotalCount != cards {
		t.Fatalf("stored contacts = %+v, %v, want %d", listed, err, cards)
	}
}

// A card that cannot be stored costs that card, in the middle of a batch as at
// its edges: the cards on both sides of it are stored, and the skips are
// reported in file order whether the card was refused before it was written or
// by the store when the batch was.
func TestPostgres_ImportSkipsABadCardInTheMiddleOfABatchAndKeepsItsNeighbours(t *testing.T) {
	database, user, book := importFixture(t)
	if _, err := database.Contacts.Upsert(t.Context(), store.Contact{
		AddressBookID: book.ID, UID: "another-uid", ResourceName: "taken", RawVCard: lockTestCard("another-uid", "Holds the name"), ETag: "e",
	}); err != nil {
		t.Fatal(err)
	}
	const cards = 450
	var file strings.Builder
	for i := 1; i <= cards; i++ {
		switch i {
		case 100:
			file.WriteString("BEGIN:VCARD\r\nVERSION:3.0\r\nUID:nameless\r\nEND:VCARD\r\n")
		case 275:
			file.WriteString(lockTestCard("taken", "Wants a name another UID holds"))
		default:
			fmt.Fprintf(&file, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:card-%03d\r\nFN:Card %d\r\nEND:VCARD\r\n", i, i)
		}
	}
	result, err := NewService(database).ImportVCards(t.Context(), user, book.ID, file.String())
	if err != nil {
		t.Fatalf("ImportVCards: %v", err)
	}
	if result.Imported != cards-2 || len(result.Skipped) != 2 {
		t.Fatalf("result = %d imported, skipped %+v, want %d imported and 2 skipped", result.Imported, result.Skipped, cards-2)
	}
	if first, second := result.Skipped[0], result.Skipped[1]; first.Card != 100 || first.Code != ImportSkipMissingFN || second.Card != 275 || second.Code != ImportSkipDuplicateUID {
		t.Fatalf("skipped = %+v, want card 100 without a name, then card 275 for a name another UID holds", result.Skipped)
	}
	for _, uid := range []string{"card-099", "card-101", "card-274", "card-276", "card-450"} {
		if c, err := database.Contacts.GetByUID(t.Context(), book.ID, uid); err != nil || c == nil {
			t.Errorf("contact %q next to a skipped card was not stored: %v", uid, err)
		}
	}
}

// A card for a UID the book holds replaces that contact, and a UID the file
// repeats is stored as it would be one card at a time: the later card replaces
// the earlier.
func TestPostgres_ImportReplacesWhatTheBookHoldsAndWhatTheFileRepeats(t *testing.T) {
	database, user, book := importFixture(t)
	ctx := t.Context()
	service := NewService(database)
	if _, _, err := service.CreateContact(ctx, user, book.ID, UpsertInput{RawVCard: lockTestCard("held", "Old")}); err != nil {
		t.Fatal(err)
	}
	file := lockTestCard("held", "Replaced") + lockTestCard("again", "First") + lockTestCard("other", "Other") + lockTestCard("again", "Second")
	result, err := service.ImportVCards(ctx, user, book.ID, file)
	if err != nil {
		t.Fatalf("ImportVCards: %v", err)
	}
	if result.Imported != 4 || len(result.Skipped) != 0 {
		t.Fatalf("result = %+v, want all four cards imported", result)
	}
	for uid, want := range map[string]string{"held": "FN:Replaced", "again": "FN:Second", "other": "FN:Other"} {
		c, err := database.Contacts.GetByUID(ctx, book.ID, uid)
		if err != nil || c == nil || !strings.Contains(c.RawVCard, want) {
			t.Errorf("contact %q = %+v, %v, want %s", uid, c, err, want)
		}
	}
	if listed, err := database.Contacts.ListForBookPaginated(ctx, book.ID, 10, 0); err != nil || listed.TotalCount != 3 {
		t.Errorf("contacts in the book = %+v, %v, want 3", listed, err)
	}
}

// Every imported card gets what a single write of it gives: its own ETag, a
// change a sync-collection report lists, and a move of the book's CTag.
func TestPostgres_ImportedCardsEachGetAnETagASyncChangeAndACTagMove(t *testing.T) {
	database, user, book := importFixture(t)
	ctx := t.Context()
	before, err := database.AddressBooks.GetByID(ctx, book.ID)
	if err != nil {
		t.Fatal(err)
	}
	const cards = 30
	if _, err := NewService(database).ImportVCards(ctx, user, book.ID, threeLineCards(cards)); err != nil {
		t.Fatalf("ImportVCards: %v", err)
	}
	after, err := database.AddressBooks.GetByID(ctx, book.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.CTag != before.CTag+cards {
		t.Errorf("ctag = %d, want %d", after.CTag, before.CTag+cards)
	}
	page, err := database.Contacts.ListChangesAfter(ctx, book.ID, store.SyncCursorAt(before.UpdatedAt), false, 100)
	if err != nil || len(page.Members) != cards {
		t.Fatalf("sync changes = %+v, %v, want %d members", page, err, cards)
	}
	etags := map[string]bool{}
	for _, c := range page.Members {
		if c.ETag == "" || etags[c.ETag] {
			t.Errorf("contact %q has ETag %q, want one of its own", c.UID, c.ETag)
		}
		etags[c.ETag] = true
	}
}

// A sharee imports under the ACL a CardDAV PUT of each card meets: a card for
// a contact the sharee may not write is skipped, and the rest are stored.
func TestPostgres_ImportByASharee(t *testing.T) {
	database, owner, book := importFixture(t)
	ctx := t.Context()
	sharee, err := database.Users.UpsertOAuthUser(ctx, "import-sharee", "import-sharee@example.test", "Sharee", "Test")
	if err != nil {
		t.Fatal(err)
	}
	service := NewService(database)
	for _, uid := range []string{"mine", "protected"} {
		if _, _, err := service.CreateContact(ctx, owner, book.ID, UpsertInput{RawVCard: lockTestCard(uid, "Owner's "+uid)}); err != nil {
			t.Fatal(err)
		}
	}
	href := "/dav/principals/" + fmt.Sprint(sharee.ID) + "/"
	bookPath := addressBookACLCollectionPath(book.ID)
	if err := database.ACLEntries.SetACL(ctx, bookPath, []store.ACLEntry{
		{PrincipalHref: href, IsGrant: true, Privilege: "read"}, {PrincipalHref: href, IsGrant: true, Privilege: "write", Position: 1},
	}); err != nil {
		t.Fatal(err)
	}
	if err := database.ACLEntries.SetACL(ctx, addressBookACLResourcePaths(book.ID, "protected")[0], []store.ACLEntry{
		{PrincipalHref: href, IsGrant: false, Privilege: "write-content"},
	}); err != nil {
		t.Fatal(err)
	}

	file := lockTestCard("mine", "Edited") + lockTestCard("protected", "Edited") + lockTestCard("fresh", "Fresh")
	result, err := service.ImportVCards(ctx, sharee, book.ID, file)
	if err != nil {
		t.Fatalf("ImportVCards: %v", err)
	}
	if result.Imported != 2 || len(result.Skipped) != 1 || result.Skipped[0].Card != 2 || result.Skipped[0].Code != ImportSkipForbidden {
		t.Fatalf("result = %+v, want card 2 skipped as forbidden and the other two imported", result)
	}
	protected, err := database.Contacts.GetByUID(ctx, book.ID, "protected")
	if err != nil || protected == nil || strings.Contains(protected.RawVCard, "Edited") {
		t.Errorf("protected contact = %+v, %v, want it unchanged", protected, err)
	}
	if mine, _ := database.Contacts.GetByUID(ctx, book.ID, "mine"); mine == nil || !strings.Contains(mine.RawVCard, "FN:Edited") {
		t.Errorf("contact the sharee may write = %+v, want it replaced", mine)
	}
}

// uidLookups counts the lookups of contacts by UID, one or many at a time,
// those that look up one UID, and the contacts they return.
type uidLookups struct {
	store.ContactRepository
	uid     string
	count   int
	queries int
	rows    int
}

func (l *uidLookups) GetByUID(ctx context.Context, bookID int64, uid string) (*store.Contact, error) {
	l.queries++
	if uid == l.uid {
		l.count++
	}
	contact, err := l.ContactRepository.GetByUID(ctx, bookID, uid)
	if contact != nil {
		l.rows++
	}
	return contact, err
}

func (l *uidLookups) ListMetadataByUIDs(ctx context.Context, bookID int64, uids []string) ([]store.Contact, error) {
	l.queries++
	if slices.Contains(uids, l.uid) {
		l.count++
	}
	found, err := l.ContactRepository.ListMetadataByUIDs(ctx, bookID, uids)
	l.rows += len(found)
	return found, err
}

// A card whose UID an earlier card of the file has not stored yet is decided
// after that card is stored, against the contact it made: as a replacement,
// from one lookup. Decided before, it would be a second creation that fails
// and is decided again.
func TestPostgres_ImportDecidesARepeatedUIDAfterStoringTheFirstCard(t *testing.T) {
	database, user, book := importFixture(t)
	lookups := &uidLookups{ContactRepository: database.Contacts, uid: "again"}
	counted := *database
	counted.Contacts = lookups
	file := lockTestCard("again", "First") + lockTestCard("again", "Second")
	result, err := NewService(&counted).ImportVCards(t.Context(), user, book.ID, file)
	if err != nil || result.Imported != 2 || len(result.Skipped) != 0 {
		t.Fatalf("ImportVCards = %+v, %v, want both cards imported", result, err)
	}
	// The first card is looked up once, for a replacement and for a clash, the
	// second again, for the contact the first made.
	if lookups.count != 2 {
		t.Errorf("the UID was looked up %d times, want 2", lookups.count)
	}
	stored, err := database.Contacts.GetByUID(t.Context(), book.ID, "again")
	if err != nil || stored == nil || !strings.Contains(stored.RawVCard, "FN:Second") {
		t.Errorf("stored contact = %+v, %v, want the second card", stored, err)
	}
}

// The cards of a batch are decided from one lookup of their UIDs, not one
// each: an import of a batch of cards, some replacing contacts the book holds,
// costs a single lookup.
func TestPostgres_ImportDecidesABatchFromOneLookup(t *testing.T) {
	database, user, book := importFixture(t)
	ctx := t.Context()
	service := NewService(database)
	if _, _, err := service.CreateContact(ctx, user, book.ID, UpsertInput{RawVCard: lockTestCard("card-00003", "Old")}); err != nil {
		t.Fatal(err)
	}
	lookups := &uidLookups{ContactRepository: database.Contacts}
	counted := *database
	counted.Contacts = lookups
	result, err := NewService(&counted).ImportVCards(ctx, user, book.ID, threeLineCards(importBatchSize))
	if err != nil || result.Imported != importBatchSize || len(result.Skipped) != 0 {
		t.Fatalf("ImportVCards = %+v, %v, want every card imported", result, err)
	}
	if lookups.queries != 1 {
		t.Errorf("the batch's cards were decided from %d lookups, want 1", lookups.queries)
	}
	replaced, err := database.Contacts.GetByUID(ctx, book.ID, "card-00003")
	if err != nil || replaced == nil || !strings.Contains(replaced.RawVCard, "FN:Card 3") {
		t.Errorf("contact the file replaces = %+v, %v, want the card of the file", replaced, err)
	}
}

// importLookupFixture is a book holding the contacts card-00000 to
// card-00999, and a service whose lookups of them are counted.
func importLookupFixture(t *testing.T) (*Service, *uidLookups, *store.User, *store.AddressBook) {
	t.Helper()
	database, user, book := importFixture(t)
	if result, err := NewService(database).ImportVCards(t.Context(), user, book.ID, threeLineCards(1000)); err != nil || result.Imported != 1000 {
		t.Fatalf("ImportVCards = %+v, %v", result, err)
	}
	lookups := &uidLookups{ContactRepository: database.Contacts}
	counted := *database
	counted.Contacts = lookups
	return NewService(&counted), lookups, user, book
}

// A card the window of cards ahead does not answer for, such as a card
// without a UID, whose new UID is looked up, or a second card of a UID whose
// first was refused, is looked up alone: looking up the window ahead again
// for each would read a window of contacts for every other card.
func TestPostgres_ImportReadsEachContactAboutOnce(t *testing.T) {
	const cards = 1000
	for name, card := range map[string]func(i int) string{
		"cards without a UID between": func(i int) string {
			if i%2 == 0 {
				return "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:New\r\nEND:VCARD\r\n"
			}
			return lockTestCard(fmt.Sprintf("card-%05d", i), "New")
		},
		"a refused card before each": func(i int) string {
			if i%2 == 0 {
				return fmt.Sprintf("BEGIN:VCARD\r\nVERSION:3.0\r\nUID:card-%05d\r\nEND:VCARD\r\n", i/2)
			}
			return lockTestCard(fmt.Sprintf("card-%05d", i/2), "New")
		},
	} {
		t.Run(name, func(t *testing.T) {
			service, lookups, user, book := importLookupFixture(t)
			var file strings.Builder
			for i := range cards {
				file.WriteString(card(i))
			}
			result, err := service.ImportVCards(t.Context(), user, book.ID, file.String())
			if err != nil || result.Imported+len(result.Skipped) != cards || result.Imported < cards/2 {
				t.Fatalf("ImportVCards = %d imported, %d skipped, %v", result.Imported, len(result.Skipped), err)
			}
			if lookups.rows > cards {
				t.Errorf("the import read %d contacts for %d cards, want at most one a card", lookups.rows, cards)
			}
		})
	}
}

// Storing a batch does not discard the contacts looked up for the cards ahead:
// a refused card leaves the batch short of the window, and looking the window
// up again after each batch would double the lookups.
func TestPostgres_ImportKeepsTheWindowAheadAcrossBatches(t *testing.T) {
	service, lookups, user, book := importLookupFixture(t)
	const cards = 1000
	var file strings.Builder
	for i := range cards {
		fn := "FN:New\r\n"
		if i%25 == 0 {
			fn = ""
		}
		fmt.Fprintf(&file, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:card-%05d\r\n%sEND:VCARD\r\n", i, fn)
	}
	result, err := service.ImportVCards(t.Context(), user, book.ID, file.String())
	if err != nil || result.Imported != cards-cards/25 || len(result.Skipped) != cards/25 {
		t.Fatalf("ImportVCards = %d imported, %d skipped, %v", result.Imported, len(result.Skipped), err)
	}
	if want := cards / importBatchSize; lookups.queries != want {
		t.Errorf("the cards were decided from %d lookups, want %d", lookups.queries, want)
	}
}

// bookLoads counts the loads of an address book. An import loads its book
// once; each card it stores again by itself, as a CardDAV PUT would be, loads
// it again.
type bookLoads struct {
	store.AddressBookRepository
	count int
}

func (b *bookLoads) GetByID(ctx context.Context, id int64) (*store.AddressBook, error) {
	b.count++
	return b.AddressBookRepository.GetByID(ctx, id)
}

// A window of cards looked up while a batch holds cards not yet stored must
// not answer for those cards' UIDs once the batch is: a later card repeating
// one would be decided as a creation against the contact the batch has since
// made, refused, and stored again by itself.
func TestPostgres_ImportDecidesCardsRepeatingAStoredBatchAgainstWhatItStored(t *testing.T) {
	database, user, book := importFixture(t)
	loads := &bookLoads{AddressBookRepository: database.AddressBooks}
	counted := *database
	counted.AddressBooks = loads
	const blocks = 20
	var file strings.Builder
	for block := range blocks {
		fmt.Fprintf(&file, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:bad-%02d\r\nEND:VCARD\r\n", block)
		for i := 1; i < importBatchSize; i++ {
			file.WriteString(lockTestCard(fmt.Sprintf("b%02d-%02d", block, i), "First"))
		}
		file.WriteString(lockTestCard(fmt.Sprintf("new-%02d", block), "New"))
		for i := 1; i < importBatchSize; i++ {
			file.WriteString(lockTestCard(fmt.Sprintf("b%02d-%02d", block, i), "Second"))
		}
	}
	const cards = blocks * 2 * importBatchSize
	start := time.Now()
	result, err := NewService(&counted).ImportVCards(t.Context(), user, book.ID, file.String())
	elapsed := time.Since(start)
	if err != nil || result.Imported != cards-blocks || len(result.Skipped) != blocks {
		t.Fatalf("ImportVCards = %d imported, %d skipped, %v; want every card but the %d refused imported", result.Imported, len(result.Skipped), err, blocks)
	}
	if loads.count != 1 {
		t.Errorf("%d cards were stored again by themselves, want none", loads.count-1)
	}
	if !raceDetectorEnabled && elapsed > defaultHTTPWriteTimeout {
		t.Errorf("import took %s, past the %s default write timeout", elapsed, defaultHTTPWriteTimeout)
	}
	replaced, err := database.Contacts.GetByUID(t.Context(), book.ID, "b07-23")
	if err != nil || replaced == nil || !strings.Contains(replaced.RawVCard, "FN:Second") {
		t.Errorf("contact the file repeats = %+v, %v, want its second card", replaced, err)
	}
}

// A card whose UID the database cannot hold, such as one with a NUL or bytes
// that are not UTF-8, is refused by itself: it is not looked up with the cards
// around it, whose lookup would fail with it.
func TestPostgres_ImportRefusesACardWithAnUnstorableUIDByItself(t *testing.T) {
	for name, uid := range map[string]string{"NUL": "bad\x00uid", "not UTF-8": "bad\xffuid"} {
		t.Run(name, func(t *testing.T) {
			database, user, book := importFixture(t)
			file := lockTestCard("valid-1", "One") + lockTestCard(uid, "Bad") + lockTestCard("valid-2", "Two")
			result, err := NewService(database).ImportVCards(t.Context(), user, book.ID, file)
			if err != nil {
				t.Fatalf("ImportVCards: %v", err)
			}
			if result.Imported != 2 || len(result.Skipped) != 1 || result.Skipped[0].Card != 2 || result.Skipped[0].Code != ImportSkipMalformed {
				t.Fatalf("result = %+v, want card 2 skipped as malformed and the other two imported", result)
			}
			for _, stored := range []string{"valid-1", "valid-2"} {
				if contact, err := database.Contacts.GetByUID(t.Context(), book.ID, stored); err != nil || contact == nil {
					t.Errorf("%s = %+v, %v, want it stored", stored, contact, err)
				}
			}
		})
	}
}

// storedBodies counts the octets of stored cards the reads of contacts return.
type storedBodies struct {
	store.ContactRepository
	octets int
}

func (b *storedBodies) GetByUID(ctx context.Context, bookID int64, uid string) (*store.Contact, error) {
	contact, err := b.ContactRepository.GetByUID(ctx, bookID, uid)
	if contact != nil {
		b.octets += len(contact.RawVCard)
	}
	return contact, err
}

func (b *storedBodies) GetByResourceName(ctx context.Context, bookID int64, resourceName string) (*store.Contact, error) {
	contact, err := b.ContactRepository.GetByResourceName(ctx, bookID, resourceName)
	if contact != nil {
		b.octets += len(contact.RawVCard)
	}
	return contact, err
}

func (b *storedBodies) ListMetadataByUIDs(ctx context.Context, bookID int64, uids []string) ([]store.Contact, error) {
	found, err := b.ContactRepository.ListMetadataByUIDs(ctx, bookID, uids)
	for _, contact := range found {
		b.octets += len(contact.RawVCard)
	}
	return found, err
}

// A card of a file replaces the contact holding its UID whole, so deciding it
// needs the contact's identity and ETag, not its body: an import of small
// replacements, and of invalid cards, for large contacts the book holds
// fetches none of the stored cards, and the replacements are still stored a
// batch to a transaction rather than one at a time.
func TestPostgres_ImportFetchesNoStoredCardsItReplaces(t *testing.T) {
	database, user, book := importFixture(t)
	ctx := t.Context()
	note := strings.Repeat("x", 256<<10)
	const contacts = 20
	var file strings.Builder
	for i := range contacts {
		uid := fmt.Sprintf("large-%02d", i)
		if _, err := database.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: uid, ResourceName: uid, ETag: "etag-" + uid,
			RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:Large\r\nNOTE:" + note + "\r\nEND:VCARD\r\n"}); err != nil {
			t.Fatal(err)
		}
		if i%2 == 0 {
			file.WriteString(lockTestCard(uid, "Small"))
		} else {
			fmt.Fprintf(&file, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:%s\r\nEND:VCARD\r\n", uid)
		}
	}
	bodies := &storedBodies{ContactRepository: database.Contacts}
	loads := &bookLoads{AddressBookRepository: database.AddressBooks}
	counted := *database
	counted.Contacts, counted.AddressBooks = bodies, loads

	result, err := NewService(&counted).ImportVCards(ctx, user, book.ID, file.String())
	if err != nil || result.Imported != contacts/2 || len(result.Skipped) != contacts/2 {
		t.Fatalf("ImportVCards = %d imported, skipped %+v, %v; want the %d replacements imported and the rest skipped", result.Imported, result.Skipped, err, contacts/2)
	}
	for _, skip := range result.Skipped {
		if skip.Code != ImportSkipMissingFN {
			t.Errorf("skipped %+v, want it skipped for its missing FN", skip)
		}
	}
	if bodies.octets != 0 {
		t.Errorf("the import fetched %d octets of stored cards, want none", bodies.octets)
	}
	if loads.count != 1 {
		t.Errorf("%d replacements were stored again by themselves, want none", loads.count-1)
	}
	for i := range contacts {
		uid := fmt.Sprintf("large-%02d", i)
		stored, err := database.Contacts.GetByUID(ctx, book.ID, uid)
		if err != nil || stored == nil {
			t.Fatalf("contact %q = %v, %v", uid, stored, err)
		}
		if replaced := strings.Contains(stored.RawVCard, "FN:Small"); replaced != (i%2 == 0) {
			t.Errorf("contact %q replaced = %t, want %t", uid, replaced, i%2 == 0)
		}
	}
}

// A batch is bounded by the size of its cards as well as by their number: a
// file of large cards is stored over several transactions, none holding more
// than importBatchBytes of cards besides the card that reached the bound. The
// cards a batch creates are inserted by one statement, so the rows sharing the
// transaction ID that wrote them are of one batch.
func TestPostgres_ImportBoundsABatchByTheSizeOfItsCards(t *testing.T) {
	pool := pgtest.Open(t, "calcard_contacts_test", pgtest.RepoPath(t, "db.sql"), 5)
	database := store.New(pool)
	ctx := t.Context()
	user, err := database.Users.UpsertOAuthUser(ctx, "import-size", "import-size@example.test", "Import", "Size")
	if err != nil {
		t.Fatal(err)
	}
	book, err := database.AddressBooks.Create(ctx, store.AddressBook{UserID: user.ID, Name: "Import"})
	if err != nil {
		t.Fatal(err)
	}
	const cardSize = 512 << 10
	const cards = 2*importBatchBytes/cardSize + 1
	note := strings.Repeat("x", cardSize)
	var file strings.Builder
	for i := range cards {
		fmt.Fprintf(&file, "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:large-%02d\r\nFN:Large\r\nNOTE:%s\r\nEND:VCARD\r\n", i, note)
	}
	result, err := NewService(database).ImportVCards(ctx, user, book.ID, file.String())
	if err != nil || result.Imported != cards || len(result.Skipped) != 0 {
		t.Fatalf("ImportVCards = %d imported, skipped %+v, %v; want all %d imported", result.Imported, result.Skipped, err, cards)
	}
	rows, err := pool.QueryContext(ctx, `SELECT xmin::text, SUM(octet_length(raw_vcard)) FROM contacts WHERE address_book_id=$1 GROUP BY xmin::text`, book.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var xid string
		var size int
		if err := rows.Scan(&xid, &size); err != nil {
			t.Fatal(err)
		}
		if size > importBatchBytes+cardSize+1024 {
			t.Errorf("transaction %s stored %d octets of cards, want at most %d besides the card reaching it", xid, size, importBatchBytes)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}
