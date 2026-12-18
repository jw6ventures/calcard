package dav

import (
	"context"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"time"

	"github.com/jw6ventures/calcard/internal/store"
)

// birthdayCalendarID is a special virtual calendar ID for birthdays from contacts.
const birthdayCalendarID int64 = -1

const birthdayCalendarName = "Birthdays"

const birthdayCalendarDescription = "Contact birthdays from your address books"

func birthdayCalendarHref() string {
	return ensureCollectionHref(collectionResourcePath(calendarPrefix, birthdayCalendarID))
}

// birthdayCollectionState versions the generated birthday collection. The
// collection is built from every contact the user owns, and the address books
// those contacts live in already carry that state: a book's ctag counts every
// contact inserted, updated and deleted in it, and the number of books catches
// a book removed whole, which takes its contacts with it without touching any
// surviving book. The ctag moves for contacts carrying no birthday too, so the
// collection is re-read more often than its content strictly changes -- the
// error a client can absorb, unlike a change it is never told about.
type birthdayCollectionState struct {
	books     int
	ctagSum   int64
	updatedAt time.Time
	// year is the calendar year the collection is generated in. Whether a
	// stored year counts as a birth year depends on it, so it versions the
	// collection too.
	year int
}

// birthdayGeneratorVersion names how events are generated from contacts. A
// change to that moves every resource's body or href without touching an
// address book, so it is part of the collection's version and a client holding
// a token from before resynchronizes once.
const birthdayGeneratorVersion = 5

// tag is the state rendered as one opaque token. updatedAt is carried alongside
// the counts because a book removed and another added can land on the same pair
// of counts, and it cannot land on the same instant.
func (s birthdayCollectionState) tag() string {
	return fmt.Sprintf("g%d-y%d-%d-%d-%d", birthdayGeneratorVersion, s.year, s.books, s.ctagSum, syncTokenNanos(s.updatedAt))
}

func (s birthdayCollectionState) syncToken() string {
	return buildSyncTokenWithState(syncKindCalendar, birthdayCalendarID, s.updatedAt, s.tag())
}

// readBirthdayCollectionState reads the version of the generated collection. A
// store with no address books behind it counts no books and no ctags, which is
// the version of a collection that generates nothing.
func (h *DavServer) readBirthdayCollectionState(ctx context.Context, userID int64) (birthdayCollectionState, error) {
	source, err := h.readBirthdaySource(ctx, userID)
	if err != nil {
		return birthdayCollectionState{}, err
	}
	return birthdayCollectionStateOf(source), nil
}

// readBirthdaySource reads the state the generated collection is versioned
// by: the user's address books, in the year it is generated in. It is nil for
// a store with no address books behind it.
func (h *DavServer) readBirthdaySource(ctx context.Context, userID int64) (*store.AddressBooksState, error) {
	if h.store == nil || h.store.AddressBooks == nil {
		return nil, nil
	}
	books, err := h.store.AddressBooks.ListByUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	source := &store.AddressBooksState{UserID: userID, Year: birthdayGenerationYear(), Books: make([]store.AddressBookVersion, 0, len(books))}
	for i := range books {
		source.Books = append(source.Books, store.AddressBookVersion{ID: books[i].ID, CTag: books[i].CTag, UpdatedAt: books[i].UpdatedAt})
	}
	return source, nil
}

// birthdayCollectionStateOf is the version of the collection generated from
// source, nil for one with no address books.
func birthdayCollectionStateOf(source *store.AddressBooksState) birthdayCollectionState {
	if source == nil {
		return birthdayCollectionState{year: birthdayGenerationYear()}
	}
	state := birthdayCollectionState{year: source.Year, books: len(source.Books)}
	for _, book := range source.Books {
		state.ctagSum += book.CTag
		if book.UpdatedAt.After(state.updatedAt) {
			state.updatedAt = book.UpdatedAt
		}
	}
	return state
}

func birthdayCalendarCollection(href, principalHref string, state birthdayCollectionState) response {
	description := birthdayCalendarDescription
	return birthdayCalendarCollectionResponse(href, birthdayCalendarName, store.Calendar{Description: &description}, principalHref, state.syncToken(), state.tag())
}

func birthdayCalendarCollectionResponse(href, name string, cal store.Calendar, principalHref, syncToken, ctag string) response {
	resp := calendarCollectionPropstatResponse(href, name, cal, principalHref, syncToken, ctag)
	p := &resp.Propstat[0].Prop
	p.CurrentUserPrivilegeSet = birthdayCalendarCurrentUserPrivilegeSet()
	p.CalendarServerReadOnly = &struct{}{}
	return resp
}

// birthdayCalendarPrivilegeNames is what the generated birthday collection
// grants its owner. It is read-only and has no stored calendar row, so it is
// both the privilege set the collection advertises and the set the privilege
// checks enforce, rather than two lists that can drift apart.
var birthdayCalendarPrivilegeNames = []string{
	"read", "read-free-busy", "read-acl", "read-current-user-privilege-set",
}

func birthdayCalendarCurrentUserPrivilegeSet() *currentUserPrivilegeSet {
	return currentUserPrivilegeSetForNames(birthdayCalendarPrivilegeNames)
}

func isBirthdayCalendarTarget(target davTarget) bool {
	if !target.Valid || target.Domain != davPathCalendar {
		return false
	}
	calendarID, err := strconv.ParseInt(target.CollectionSegment, 10, 64)
	return err == nil && calendarID == birthdayCalendarID
}

func isBirthdayCalendarPath(ctx context.Context, rawPath string) bool {
	return isBirthdayCalendarTarget(parsedDAVTarget(ctx, rawPath))
}

func isBirthdayCalendarMutation(method string) bool {
	return slices.Contains(birthdayWriteMethods, method)
}

func rejectBirthdayCalendarMutation(w http.ResponseWriter, r *http.Request) bool {
	if r == nil || !isBirthdayCalendarMutation(r.Method) || !isBirthdayCalendarPath(r.Context(), r.URL.Path) {
		return false
	}
	http.Error(w, "birthday calendar is read-only", http.StatusForbidden)
	return true
}

// listBoundedBirthdayContacts reads the contacts the generated collection is
// built from, under the same row budget a stored collection is read with. The
// set spans every address book the user owns, so it is the one report read
// whose size is not bounded by a single collection -- and the one no keyset
// column orders cheaply, which is why it is read whole under a cap rather than
// a page at a time. One row past the budget is enough to know the report cannot
// answer over the complete set.
func (h *DavServer) listBoundedBirthdayContacts(ctx context.Context, userID int64) ([]store.Contact, error) {
	rowLimit := h.reportCandidateRowLimit()
	// A budget turned off is carried as math.MaxInt, which has no room for the
	// extra row. Asking for the budget itself then reads one row short of
	// knowing the set is complete, which no collection can reach anyway.
	readLimit := rowLimit
	if readLimit < math.MaxInt {
		readLimit++
	}
	contacts, err := h.store.Contacts.ListWithBirthdaysByUserLimit(ctx, userID, readLimit)
	if err != nil {
		return nil, err
	}
	if len(contacts) > rowLimit {
		return nil, errTooManyCandidateRows
	}
	return contacts, nil
}
