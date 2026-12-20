package store

import (
	"reflect"
	"strings"
	"testing"
)

// GetBirthdayContact reads one contact exactly as ListWithBirthdaysByUserLimit
// lists it: only from a book the user owns, only with a birthday, and without
// its stored vCard.
func TestPostgresGetBirthdayContactMatchesBirthdayListing(t *testing.T) {
	s := newPostgresStore(t)
	ctx := t.Context()
	owner, err := s.Users.UpsertOAuthUser(ctx, "bday-owner", "bday-owner@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	other, err := s.Users.UpsertOAuthUser(ctx, "bday-other", "bday-other@example.test", "", "")
	if err != nil {
		t.Fatal(err)
	}
	book, err := s.AddressBooks.Create(ctx, AddressBook{UserID: owner.ID, Name: "mine"})
	if err != nil {
		t.Fatal(err)
	}
	foreign, err := s.AddressBooks.Create(ctx, AddressBook{UserID: other.ID, Name: "theirs"})
	if err != nil {
		t.Fatal(err)
	}
	photo := "PHOTO;ENCODING=b;TYPE=JPEG:" + strings.Repeat("A", 256<<10) + "\r\n"
	add := func(bookID int64, uid, lines string) {
		raw := "BEGIN:VCARD\r\nVERSION:3.0\r\n" + lines + "END:VCARD\r\n"
		if _, err := s.Contacts.Upsert(ctx, Contact{AddressBookID: bookID, UID: uid, ResourceName: uid, RawVCard: raw, ETag: "e-" + uid}); err != nil {
			t.Fatalf("store %q: %v", uid, err)
		}
	}
	add(book.ID, "alice", "FN:Alice\r\nBDAY:1990-05-15\r\n"+photo)
	add(book.ID, "nobday", "FN:Nobody\r\n")
	add(foreign.ID, "private", "FN:Private\r\nBDAY:1981-04-04\r\n")

	listed, err := s.Contacts.ListWithBirthdaysByUserLimit(ctx, owner.ID, 10)
	if err != nil || len(listed) != 1 {
		t.Fatalf("ListWithBirthdaysByUserLimit = %v, %v", listed, err)
	}
	got, err := s.Contacts.GetBirthdayContact(ctx, owner.ID, book.ID, "alice")
	if err != nil {
		t.Fatalf("GetBirthdayContact: %v", err)
	}
	if got == nil || !reflect.DeepEqual(*got, listed[0]) {
		t.Fatalf("GetBirthdayContact = %+v, want %+v", got, listed[0])
	}
	if got.RawVCard != "" {
		t.Fatalf("GetBirthdayContact read the stored vCard (%d bytes)", len(got.RawVCard))
	}
	for _, tc := range []struct {
		name         string
		user, bookID int64
		uid          string
	}{
		{"missing birthday", owner.ID, book.ID, "nobday"},
		{"missing contact", owner.ID, book.ID, "nobody"},
		{"foreign book", owner.ID, foreign.ID, "private"},
		{"another user", other.ID, book.ID, "alice"},
	} {
		c, err := s.Contacts.GetBirthdayContact(ctx, tc.user, tc.bookID, tc.uid)
		if err != nil || c != nil {
			t.Errorf("%s: GetBirthdayContact = %+v, %v; want nil, nil", tc.name, c, err)
		}
	}
}
