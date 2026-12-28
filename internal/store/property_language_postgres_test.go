package store

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// withoutPool is s with its transactional paths off, leaving the repositories
// alone to serve the fallbacks a Store without a pool takes.
func withoutPool(s *Store) *Store {
	fallback := *s
	fallback.pool = nil
	return &fallback
}

// A member's COPY or MOVE takes its dead properties' languages with it,
// whichever path of the store makes it.
func TestPostgres_MemberTransfersCarryPropertyLanguages(t *testing.T) {
	ctx := context.Background()
	s := newPostgresStore(t)
	userID, calendar := newPostgresCalendar(t, s, "language-source")
	target, err := s.Calendars.Create(ctx, Calendar{UserID: userID, Name: "Target"})
	if err != nil {
		t.Fatal(err)
	}
	var books [2]int64
	for i := range books {
		book, err := s.AddressBooks.Create(ctx, AddressBook{UserID: userID, Name: fmt.Sprintf("book-%d", i)})
		if err != nil {
			t.Fatal(err)
		}
		books[i] = book.ID
	}
	for storeName, st := range map[string]*Store{"transaction": s, "fallback": withoutPool(s)} {
		for _, transfer := range []struct {
			name     string
			from, to string
			seed     func(uid string) error
			run      func(uid, from, to string) error
		}{
			{
				name: "event move", from: calendarCollectionLockPath(calendar), to: calendarCollectionLockPath(target.ID),
				seed: func(uid string) error {
					_, err := s.Events.Upsert(ctx, Event{CalendarID: calendar, UID: uid, ResourceName: uid, RawICAL: postgresCalendarObject(uid, uid), ETag: uid})
					return err
				},
				run: func(uid, from, to string) error {
					return st.MoveEventAndState(ctx, calendar, target.ID, uid, uid, from, to, "")
				},
			},
			{
				name: "contact move", from: addressBookCollectionLockPath(books[0]), to: addressBookCollectionLockPath(books[1]),
				seed: func(uid string) error { return seedLanguageContact(ctx, s, books[0], uid) },
				run: func(uid, from, to string) error {
					return st.MoveContactAndState(ctx, books[0], books[1], uid, uid, from, to, "", languageContactExpectation(uid), nil)
				},
			},
			{
				name: "contact copy", from: addressBookCollectionLockPath(books[0]), to: addressBookCollectionLockPath(books[1]),
				seed: func(uid string) error { return seedLanguageContact(ctx, s, books[0], uid) },
				run: func(uid, from, to string) error {
					_, err := st.CopyContactAndState(ctx, books[0], books[1], uid, uid, "copy-"+uid, from, to, "", languageContactExpectation(uid), nil)
					return err
				},
			},
		} {
			t.Run(storeName+" "+transfer.name, func(t *testing.T) {
				uid := strings.ReplaceAll(storeName+"-"+transfer.name, " ", "-")
				from, to := MemberStatePath(transfer.from, uid), MemberStatePath(transfer.to, uid)
				if err := transfer.seed(uid); err != nil {
					t.Fatal(err)
				}
				if err := s.DeadProperties.Apply(ctx, from, []DeadPropertyMutation{
					{NamespaceURI: "urn:x", LocalName: "note", InnerXML: "wert", Lang: "de"},
					{NamespaceURI: "urn:x", LocalName: "plain", InnerXML: "v"},
				}); err != nil {
					t.Fatal(err)
				}
				if err := transfer.run(uid, from, to); err != nil {
					t.Fatal(err)
				}
				properties, err := s.DeadProperties.ListByResources(ctx, []string{to})
				if err != nil || len(properties) != 2 {
					t.Fatalf("destination properties = %+v, %v; want 2", properties, err)
				}
				if properties[0].Lang != "de" || properties[1].Lang != "" {
					t.Errorf("destination languages = %q and %q, want %q and none", properties[0].Lang, properties[1].Lang, "de")
				}
			})
		}
	}
}

func seedLanguageContact(ctx context.Context, s *Store, bookID int64, uid string) error {
	_, err := s.Contacts.Upsert(ctx, Contact{AddressBookID: bookID, UID: uid, ResourceName: uid, RawVCard: languageContactBody(uid), ETag: uid})
	return err
}

func languageContactBody(uid string) string {
	return "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:" + uid + "\r\nN:" + uid + ";;;;\r\nEND:VCARD\r\n"
}

func languageContactExpectation(uid string) ContactTransferExpectation {
	return ContactTransferExpectation{Source: DAVResourceState{Exists: true, UID: uid, ResourceName: uid, ETag: uid, RawData: languageContactBody(uid)}}
}

// A property patch fails over a language changed since the patch read the
// collection, though no text did, rather than write the old one back.
func TestPostgres_PropertyPatchFailsOverALanguageChangedMeanwhile(t *testing.T) {
	ctx := context.Background()
	s := newPostgresStore(t)
	userID, calendarID := newPostgresCalendar(t, s, "language-guard")
	created, err := s.AddressBooks.Create(ctx, AddressBook{UserID: userID, Name: "guarded"})
	if err != nil {
		t.Fatal(err)
	}
	text, de, fr := "text", "de", "fr"
	calendarProps := CalendarProperties{Name: text, NameLang: &de, Description: &text, DescriptionLang: &de}
	bookProps := AddressBookProperties{DisplayName: &text, DisplayNameLang: &de, Description: &text, DescriptionLang: &de}
	for storeName, st := range map[string]*Store{"transaction": s, "fallback": withoutPool(s)} {
		patchCalendar := func(base, props CalendarProperties) error {
			return st.PatchCalendarProperties(ctx, calendarID, CalendarPatchBase{Properties: base}, props, calendarCollectionLockPath(calendarID), nil, nil, nil)
		}
		patchBook := func(base, props AddressBookProperties) error {
			return st.PatchAddressBookProperties(ctx, created.ID, AddressBookPatchBase{Properties: base}, props, addressBookCollectionLockPath(created.ID), nil, nil, nil)
		}
		staleName, staleDescription := calendarProps, calendarProps
		staleName.NameLang, staleDescription.DescriptionLang = &fr, nil
		staleDisplayName, staleBookDescription := bookProps, bookProps
		staleDisplayName.DisplayNameLang, staleBookDescription.DescriptionLang = nil, &fr
		for name, patch := range map[string]struct {
			stale, current func() error
		}{
			"calendar name":            {func() error { return patchCalendar(staleName, calendarProps) }, func() error { return patchCalendar(calendarProps, calendarProps) }},
			"calendar description":     {func() error { return patchCalendar(staleDescription, calendarProps) }, func() error { return patchCalendar(calendarProps, calendarProps) }},
			"address book name":        {func() error { return patchBook(staleDisplayName, bookProps) }, func() error { return patchBook(bookProps, bookProps) }},
			"address book description": {func() error { return patchBook(staleBookDescription, bookProps) }, func() error { return patchBook(bookProps, bookProps) }},
		} {
			t.Run(storeName+" "+name, func(t *testing.T) {
				if err := s.Calendars.UpdateProperties(ctx, calendarID, calendarProps); err != nil {
					t.Fatal(err)
				}
				if err := s.AddressBooks.UpdateProperties(ctx, created.ID, bookProps); err != nil {
					t.Fatal(err)
				}
				if err := patch.stale(); !errors.Is(err, ErrResourceStateChanged) {
					t.Errorf("patch over a changed language = %v, want ErrResourceStateChanged", err)
				}
				if err := patch.current(); err != nil {
					t.Errorf("patch over the state it read = %v", err)
				}
			})
		}
	}
}

// Renaming a collection by its owner clears the language of the name it
// replaces, keeps the one of a name it leaves as it was, and never touches the
// description's.
func TestPostgres_RenameClearsTheLanguageOfTheName(t *testing.T) {
	ctx := context.Background()
	s := newPostgresStore(t)
	userID, calendarID := newPostgresCalendar(t, s, "language-rename")
	book, err := s.AddressBooks.Create(ctx, AddressBook{UserID: userID, Name: "renamed"})
	if err != nil {
		t.Fatal(err)
	}
	name, de, color := "Arbeit", "de", "#112233"
	languages := func(t *testing.T) (calendarName, calendarDescription, bookName, bookDescription *string) {
		t.Helper()
		cal, err := s.Calendars.GetByID(ctx, calendarID)
		if err != nil {
			t.Fatal(err)
		}
		stored, err := s.AddressBooks.GetByID(ctx, book.ID)
		if err != nil {
			t.Fatal(err)
		}
		return cal.NameLang, cal.DescriptionLang, stored.DisplayNameLang, stored.DescriptionLang
	}
	for storeName, st := range map[string]*Store{"transaction": s, "fallback": withoutPool(s)} {
		for renameName, rename := range map[string]func(to string) error{
			"rename": func(to string) error {
				return st.RenameCalendarAndState(ctx, userID, calendarID, to, nil, false, nil)
			},
			"rename and recolour": func(to string) error {
				return st.RenameCalendarAndState(ctx, userID, calendarID, to, &color, true, nil)
			},
		} {
			for _, to := range []string{name, "Work"} {
				t.Run(fmt.Sprintf("%s %s to %s", storeName, renameName, to), func(t *testing.T) {
					if err := s.Calendars.UpdateProperties(ctx, calendarID, CalendarProperties{Name: name, NameLang: &de, Description: &name, DescriptionLang: &de}); err != nil {
						t.Fatal(err)
					}
					if err := s.AddressBooks.UpdateProperties(ctx, book.ID, AddressBookProperties{DisplayName: &name, DisplayNameLang: &de, Description: &name, DescriptionLang: &de}); err != nil {
						t.Fatal(err)
					}
					if err := rename(to); err != nil {
						t.Fatal(err)
					}
					if err := st.SetAddressBookDisplayNameAndState(ctx, userID, book.ID, to, nil); err != nil {
						t.Fatal(err)
					}
					var want *string
					if to == name {
						want = &de
					}
					calendarName, calendarDescription, bookName, bookDescription := languages(t)
					if !sameOptionalText(calendarName, want) || !sameOptionalText(bookName, want) {
						t.Errorf("name languages = %s and %s, want %s", stringPointer(calendarName), stringPointer(bookName), stringPointer(want))
					}
					if !sameOptionalText(calendarDescription, &de) || !sameOptionalText(bookDescription, &de) {
						t.Errorf("description languages = %s and %s, want both kept", stringPointer(calendarDescription), stringPointer(bookDescription))
					}
				})
			}
		}
	}
}

// A property's language counts in what it stores and in what a read of it is
// charged, in the database as in DeadPropertyStoredSize and
// DeadPropertyReadSize; a names-only read, which does not return it, is not
// charged for it.
func TestPostgres_PropertyLanguageCountsInItsSize(t *testing.T) {
	ctx := context.Background()
	pool := newPostgresPool(t)
	s := New(pool)
	path := uniqueDAVCollectionPath("/dav/calendars")
	if err := s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{
		{NamespaceURI: "urn:x", LocalName: "a", InnerXML: "v", Lang: "zh-Hant-TW"},
		{NamespaceURI: "urn:x", LocalName: "b", InnerXML: "v", Lang: "zh-Hant-TW"},
	}); err != nil {
		t.Fatal(err)
	}
	usage, err := deadPropertyUsageTx(ctx, pool, path)
	if want := int64(2 * DeadPropertyStoredSize("urn:x", "a", "v", "zh-Hant-TW")); err != nil || usage.Bytes != want {
		t.Errorf("usage = %+v, %v; want %d octets", usage, err, want)
	}

	whole := DeadPropertyReadSize(DeadProperty{ResourcePath: path, NamespaceURI: "urn:x", LocalName: "a", InnerXML: "v", Lang: "zh-Hant-TW"})
	named := DeadPropertyReadSize(DeadProperty{ResourcePath: path, NamespaceURI: "urn:x", LocalName: "a"})
	for _, tc := range []struct {
		name     string
		read     func(maxBytes int) (DeadPropertyPage, error)
		size     int
		wantLang string
	}{
		{"values", func(maxBytes int) (DeadPropertyPage, error) {
			return s.DeadProperties.ListByResourcesSelected(ctx, []string{path}, nil, nil, maxBytes)
		}, whole, "zh-Hant-TW"},
		{"names", func(maxBytes int) (DeadPropertyPage, error) {
			return s.DeadProperties.ListNamesByResources(ctx, []string{path}, nil, maxBytes)
		}, named, ""},
	} {
		page, err := tc.read(2 * tc.size)
		if err != nil || len(page.Properties) != 2 || page.Properties[1].Lang != tc.wantLang {
			t.Errorf("%s under a cap of both = %+v, %v; want both with language %q", tc.name, page, err, tc.wantLang)
		}
		page, err = tc.read(2*tc.size - 1)
		if err != nil || len(page.Properties) != 1 || !page.Truncated || page.NextSize != tc.size {
			t.Errorf("%s one octet short = %+v, %v; want one and the next of %d", tc.name, page, err, tc.size)
		}
	}
}
