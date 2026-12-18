package contacts

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/jw6ventures/calcard/internal/store"
	"github.com/jw6ventures/calcard/internal/vcard"
)

// ImportResult reports a VCF import: how many cards were stored and why each
// other card was not.
type ImportResult struct {
	Imported int
	Skipped  []ImportSkip
}

// ImportSkip is one card an import did not store. Card is its 1-based position
// in the file; UID is empty when the card carries none.
type ImportSkip struct {
	Card   int
	UID    string
	Code   ImportSkipCode
	Reason string
}

// ImportSkipCode classifies why a card was skipped. Reason is the detail, and
// may quote the file; Code never does.
type ImportSkipCode string

const (
	ImportSkipMissingFN          ImportSkipCode = "missing-fn"
	ImportSkipUnsupportedCharset ImportSkipCode = "unsupported-charset"
	ImportSkipMalformed          ImportSkipCode = "malformed"
	ImportSkipDuplicateUID       ImportSkipCode = "duplicate-uid"
	ImportSkipForbidden          ImportSkipCode = "forbidden"
	ImportSkipChanged            ImportSkipCode = "changed"
	ImportSkipLocked             ImportSkipCode = "locked"
	ImportSkipInvalid            ImportSkipCode = "invalid"
)

// importBatchSize is how many cards one transaction stores: the most the store
// takes in a batch.
const importBatchSize = store.MaxContactObjectBatch

// importBatchBytes bounds the cards one transaction stores by their size as
// well: a batch is stored once its cards reach it, so a file of large cards is
// neither held nor sent to the database a full batch at a time.
const importBatchBytes = 4 << 20

// ImportVCards stores every card in a VCF file. A card whose UID the book
// already holds replaces that contact; any other card is created. vCard 2.1
// cards are converted to vCard 3.0. A card that cannot be stored is skipped
// with its reason; an error is returned only when the book cannot be written
// at all or the store fails.
//
// Cards are stored a batch to a transaction, each as a CardDAV PUT of it would
// be: checked against the ACL and the locks, and given its own ETag and sync
// change. A card the store refuses costs that card alone. A card whose
// contact changed while the batch was being stored is decided and stored again
// by itself.
func (s *Service) ImportVCards(ctx context.Context, user *store.User, bookID int64, content string) (ImportResult, error) {
	var result ImportResult
	book, err := s.loadAddressBookWithPrivilege(ctx, user, bookID, "", "bind")
	if err != nil {
		return result, err
	}
	cards := vcard.SplitCards(content)
	if len(cards) == 0 {
		return result, fmt.Errorf("%w: no contacts found in file", ErrBadRequest)
	}
	file := &importFile{cards: cards}
	lookups := &importLookups{contacts: s.store.Contacts, file: file}
	batch := importBatch{service: s, user: user, book: book, result: &result, lookups: lookups}
	for i := range cards {
		file.pass(i)
		prepared := file.card(i)
		card, uid, err := prepared.card, prepared.uid, prepared.err
		if err == nil && batch.holds(uid) {
			if err := batch.flush(ctx); err != nil {
				return result, err
			}
		}
		var write store.ContactObjectWrite
		if err == nil {
			lookups.next = i
			write, err = s.importWrite(ctx, user, book, uid, card, lookups.getByUID)
			lookups.decided(uid)
		}
		if err != nil {
			if err := batch.skip(i+1, uid, err); err != nil {
				return result, err
			}
			continue
		}
		batch.add(importedCard{position: i + 1, uid: uid, card: card, write: write})
		if len(batch.cards) == importBatchSize || batch.bytes >= importBatchBytes {
			if err := batch.flush(ctx); err != nil {
				return result, err
			}
		}
	}
	if err := batch.flush(ctx); err != nil {
		return result, err
	}
	slices.SortStableFunc(result.Skipped, func(a, b ImportSkip) int { return a.Card - b.Card })
	return result, nil
}

// importFile prepares the cards of a file for the import: as the import
// reaches each, or as it looks up the cards ahead. A card of the file is
// dropped once it is prepared, and a prepared card once the import passes it,
// so the import holds the cards it has yet to reach and none it has passed.
type importFile struct {
	cards []string
	// prepared holds the prepared cards from position from on.
	prepared []fileCard
	from     int
}

// fileCard is a card of the file as the import identifies it, or the error
// that refuses it. The UID of a refused card is only reported.
type fileCard struct {
	card string
	uid  string
	err  error
}

// card returns the prepared card at position i, which the import has not
// passed.
func (f *importFile) card(i int) fileCard {
	for next := f.from + len(f.prepared); next <= i; next++ {
		f.prepared = append(f.prepared, prepareImportCard(f.cards[next]))
		f.cards[next] = ""
	}
	return f.prepared[i-f.from]
}

// pass drops the prepared cards before position i.
func (f *importFile) pass(i int) {
	passed := min(i-f.from, len(f.prepared))
	f.prepared = slices.Delete(f.prepared, 0, passed)
	f.from = i
}

// prepareImportCard identifies the card by the UID it will be stored under.
// The UID is cloned so that it does not hold the card, the unfolded copy of it
// that it is read from, after the card is dropped.
func prepareImportCard(raw string) fileCard {
	card, err := importableCard(raw)
	if err != nil {
		return fileCard{uid: strings.Clone(vcard.UID(raw)), err: err}
	}
	return fileCard{card: card, uid: strings.Clone(vcard.UID(card))}
}

// importedCard is a card of the file decided into the write that stores it.
type importedCard struct {
	position int
	uid      string
	card     string
	write    store.ContactObjectWrite
}

// importLookups finds the contacts the cards of an import replace. A card the
// window of looked-up cards has passed looks up the UIDs of the cards ahead in
// the file too, a batch's worth in one query, so the cards of a batch are
// decided from one lookup rather than one each. Any other UID the window does
// not hold is looked up alone.
//
// A contact is read without its body: a card of the file replaces the contact
// whole, so deciding it takes the contact's identity and ETag, and its write
// pins the body it replaces by them (store.DAVResourceState.BodyUnread). A
// window of contacts so costs the same whatever the size of the cards the book
// holds.
//
// A contact is kept only until its card is decided: rejected cards never fill
// a batch, so keeping what was looked up until a batch is stored would let a
// file of invalid cards naming the contacts of a book hold every contact of
// it. A window can be looked up while a batch holds cards not yet stored, so
// storing the batch drops what the window holds for their UIDs too. A later
// card of such a UID is decided against a fresh lookup, so it replaces the
// contact the earlier card made.
type importLookups struct {
	contacts store.ContactRepository
	file     *importFile
	// next is the position in the file of the card being decided, and end
	// that of the first card past the window of the latest lookup.
	next  int
	end   int
	known map[string]*store.Contact
}

// getByUID is a contactLookup that answers a contact without its body, which
// only a card replacing the contact whole is decided on.
func (l *importLookups) getByUID(ctx context.Context, bookID int64, uid string) (*store.Contact, error) {
	if contact, ok := l.known[uid]; ok {
		return contact, nil
	}
	own := uid == l.file.card(l.next).uid
	if l.next < l.end || !own {
		found, err := l.contacts.ListMetadataByUIDs(ctx, bookID, []string{uid})
		if err != nil {
			return nil, err
		}
		var contact *store.Contact
		if len(found) > 0 {
			contact = &found[0]
		}
		if !own {
			return contact, nil
		}
		if l.known == nil {
			l.known = map[string]*store.Contact{}
		}
		l.known[uid] = contact
		return contact, nil
	}
	l.end = min(len(l.file.cards), l.next+importBatchSize)
	var wanted []string
	for i := l.next; i < l.end; i++ {
		// Only a card that can be stored is looked up with the others: a UID
		// the database cannot hold, such as one with a NUL, would fail the
		// lookup of every card of the window.
		if ahead := l.file.card(i); ahead.err == nil && ahead.uid != "" && !slices.Contains(wanted, ahead.uid) {
			wanted = append(wanted, ahead.uid)
		}
	}
	found, err := l.contacts.ListMetadataByUIDs(ctx, bookID, wanted)
	if err != nil {
		return nil, err
	}
	l.known = make(map[string]*store.Contact, len(wanted))
	for _, missing := range wanted {
		l.known[missing] = nil
	}
	for _, contact := range found {
		// Each contact is held apart from the others, so the contacts not yet
		// decided do not keep those that are.
		l.known[contact.UID] = &contact
	}
	return l.known[uid], nil
}

// decided drops the contact of a UID once its card is decided.
func (l *importLookups) decided(uid string) {
	delete(l.known, uid)
}

// importBatch collects the decided cards of an import until they are stored in
// one transaction.
type importBatch struct {
	service *Service
	user    *store.User
	book    *store.AddressBook
	result  *ImportResult
	lookups *importLookups
	cards   []importedCard
	uids    map[string]struct{}
	// bytes is the size of the cards the batch stores.
	bytes int
}

func (b *importBatch) add(card importedCard) {
	if b.uids == nil {
		b.uids = map[string]struct{}{}
	}
	b.uids[card.write.UID] = struct{}{}
	b.cards = append(b.cards, card)
	b.bytes += len(card.write.RawVCard)
}

// holds reports whether a card of the batch has the UID. A later card with it
// is decided only after the batch is stored, so that it is decided against the
// contact the earlier card made and replaces it, as when cards are stored one
// at a time.
func (b *importBatch) holds(uid string) bool {
	_, held := b.uids[uid]
	return held
}

// skip records the card as skipped for err, or returns err when it is the
// store failing rather than a refusal of the card.
func (b *importBatch) skip(position int, uid string, err error) error {
	if !isImportSkip(err) {
		return err
	}
	b.result.Skipped = append(b.result.Skipped, ImportSkip{Card: position, UID: uid, Code: importSkipCode(err), Reason: importSkipReason(err)})
	return nil
}

// flush stores the collected cards in one transaction. A card the store
// refuses for want of a lock or because it cannot hold its values is skipped;
// one that lost a race with another writer is decided and stored again alone.
func (b *importBatch) flush(ctx context.Context) error {
	cards := b.cards
	b.cards, b.uids, b.bytes = nil, nil, 0
	for _, card := range cards {
		b.lookups.decided(card.uid)
		b.lookups.decided(card.write.UID)
	}
	if len(cards) == 0 {
		return nil
	}
	writes := make([]store.ContactObjectWrite, len(cards))
	for i, card := range cards {
		writes[i] = card.write
	}
	outcomes, err := b.service.store.PutContactObjects(ctx, writes)
	if err != nil && !errors.Is(err, store.ErrResourceStateChanged) {
		return err
	}
	for i, card := range cards {
		refusal := store.ErrResourceStateChanged
		if outcomes != nil {
			refusal = outcomes[i].Err
		}
		refusal = contactWriteError(refusal)
		if refusal != nil && !errors.Is(refusal, ErrLocked) && !store.IsDataError(refusal) {
			refusal = b.service.importCard(ctx, b.user, b.book.ID, card.uid, card.card)
			if errors.Is(refusal, ErrChangedConcurrently) {
				refusal = b.service.settleChangedImport(ctx, b.user, b.book, card.uid, card.card)
			}
		}
		if refusal == nil {
			b.result.Imported++
			continue
		}
		if err := b.skip(card.position, card.uid, refusal); err != nil {
			return err
		}
	}
	return nil
}

// importWrite decides what storing the card does, as importCard does: it
// replaces the contact holding the card's UID, or creates one.
func (s *Service) importWrite(ctx context.Context, user *store.User, book *store.AddressBook, uid, card string, lookup contactLookup) (store.ContactObjectWrite, error) {
	input := UpsertInput{RawVCard: card}
	if uid != "" {
		write, err := s.updateWrite(ctx, user, book, uid, input, lookup)
		if !errors.Is(err, ErrNotFound) {
			return write, err
		}
	}
	body, createdUID, err := normalizeVCardPayload(input, "", "")
	if err != nil {
		if accessErr := s.requireBookPrivilege(ctx, user, book, "", "bind"); accessErr != nil {
			return store.ContactObjectWrite{}, accessErr
		}
		return store.ContactObjectWrite{}, err
	}
	return s.createWrite(ctx, user, book, createdUID, body, input, lookup)
}

// importableCard converts a vCard 2.1 card first, so the card is identified
// by the UID it will be stored under.
func importableCard(card string) (string, error) {
	if err := vcard.CheckOctets(card); err != nil {
		return card, fmt.Errorf("%w: %w", ErrBadRequest, err)
	}
	if _, err := vcard.Inspect(card, false); err == nil || vcard.Version(card) != vcard.Version21 {
		return card, nil
	}
	converted, err := vcard.Convert21To30(card)
	if err != nil {
		return card, fmt.Errorf("%w: vCard 2.1: %w", ErrBadRequest, err)
	}
	return converted, nil
}

// importCard replaces the contact holding the card's UID, or creates one. A
// contact created concurrently under that UID is then replaced as well.
func (s *Service) importCard(ctx context.Context, user *store.User, bookID int64, uid, card string) error {
	input := UpsertInput{RawVCard: card}
	if uid != "" {
		_, _, err := s.UpdateContact(ctx, user, bookID, uid, input)
		if !errors.Is(err, ErrNotFound) {
			return err
		}
	}
	_, _, err := s.CreateContact(ctx, user, bookID, input)
	if uid != "" && errors.Is(err, ErrConflict) {
		if _, _, updateErr := s.UpdateContact(ctx, user, bookID, uid, input); !errors.Is(updateErr, ErrNotFound) {
			return updateErr
		}
	}
	return err
}

// settleChangedImport answers for a card whose write kept losing while the
// import retried it, as the calendar import answers for an event another
// writer stored first: nil when the contact now holds what storing the card
// would leave and the user may write it, the refusal a fresh decision of the
// card meets, ErrConflict when the name a new contact would take is held by
// one of another UID, which refuses every create of the card, or else
// ErrPreconditionFailed.
func (s *Service) settleChangedImport(ctx context.Context, user *store.User, book *store.AddressBook, uid, card string) error {
	if uid == "" {
		return ErrPreconditionFailed
	}
	write, err := s.importWrite(ctx, user, book, uid, card, s.store.Contacts.GetByUID)
	if err != nil {
		return err
	}
	stored, err := s.store.Contacts.GetByUID(ctx, book.ID, uid)
	if err != nil {
		return err
	}
	if stored != nil && stored.RawVCard == write.RawVCard {
		return nil
	}
	holder, err := s.store.Contacts.GetByResourceName(ctx, book.ID, write.ResourceName)
	if err != nil {
		return err
	}
	if holder != nil && holder.UID != uid {
		return ErrConflict
	}
	return ErrPreconditionFailed
}

func isImportSkip(err error) bool {
	return errors.Is(err, ErrBadRequest) || errors.Is(err, ErrConflict) ||
		errors.Is(err, ErrForbidden) || errors.Is(err, ErrPreconditionFailed) ||
		errors.Is(err, ErrLocked) || store.IsDataError(err)
}

func importSkipReason(err error) string {
	switch {
	case errors.Is(err, ErrConflict):
		return "another contact already uses this UID or resource name"
	case errors.Is(err, ErrForbidden):
		return "you may not change this contact"
	case errors.Is(err, ErrPreconditionFailed):
		return "the contact changed while it was being imported"
	case errors.Is(err, ErrLocked):
		return "a WebDAV client has locked this contact or the address book"
	case store.IsDataError(err):
		return "the card holds a value the server cannot store"
	}
	return strings.TrimPrefix(err.Error(), ErrBadRequest.Error()+": ")
}

func importSkipCode(err error) ImportSkipCode {
	switch {
	case errors.Is(err, ErrConflict):
		return ImportSkipDuplicateUID
	case errors.Is(err, ErrForbidden):
		return ImportSkipForbidden
	case errors.Is(err, ErrPreconditionFailed):
		return ImportSkipChanged
	case errors.Is(err, ErrLocked):
		return ImportSkipLocked
	case errors.Is(err, vcard.ErrMissingFN):
		return ImportSkipMissingFN
	case errors.Is(err, vcard.ErrUnsupportedCharset):
		return ImportSkipUnsupportedCharset
	case errors.Is(err, vcard.ErrMalformed), store.IsDataError(err):
		return ImportSkipMalformed
	}
	return ImportSkipInvalid
}
