package store

import (
	"fmt"
	"testing"
)

// A contact's tombstone records the ACL the contact held when that ACL denied
// someone, by whichever write the contact left its name: the same transaction
// then clears the ACL or moves it away.
func TestPostgres_ContactTombstoneRecordsTheACLThatDenied(t *testing.T) {
	const guest, other = "/dav/principals/7/", "/dav/principals/8/"
	deny := []ACLEntry{{PrincipalHref: guest, Privilege: "read"}}
	remove := func(s *Store, contact *Contact, path string, _ int64) error {
		return s.DeleteContactAndState(t.Context(), contact.AddressBookID, ContactDAVResourceState(contact), path, nil)
	}
	moveTo := func(s *Store, contact *Contact, path string, book int64, name string) error {
		return s.MoveContactAndState(t.Context(), contact.AddressBookID, book, contact.UID, name, path,
			MemberStatePath(fmt.Sprintf("/dav/addressbooks/%d", book), name), "",
			ContactTransferExpectation{Source: ContactDAVResourceState(contact)}, nil)
	}
	for _, tc := range []struct {
		name  string
		acl   []ACLEntry
		leave func(s *Store, contact *Contact, path string, otherBook int64) error
		want  []ACLEntry
	}{
		{"deleted", deny, remove, deny},
		{"moved to another book", deny, func(s *Store, c *Contact, path string, book int64) error { return moveTo(s, c, path, book, "alice") }, deny},
		{"renamed", deny, func(s *Store, c *Contact, path string, _ int64) error {
			return moveTo(s, c, path, c.AddressBookID, "renamed")
		}, deny},
		{"entries keep their order",
			[]ACLEntry{{PrincipalHref: guest, IsGrant: true, Privilege: "read"}, {PrincipalHref: other, Privilege: "read", Position: 1}}, remove,
			[]ACLEntry{{PrincipalHref: guest, IsGrant: true, Privilege: "read"}, {PrincipalHref: other, Privilege: "read", Position: 1}}},
		{"grants alone", []ACLEntry{{PrincipalHref: guest, IsGrant: true, Privilege: "read"}}, remove, nil},
		{"no ACL", nil, remove, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s := New(newPostgresPool(t))
			user, err := s.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
			if err != nil {
				t.Fatal(err)
			}
			var books [2]int64
			for i := range books {
				book, err := s.AddressBooks.Create(ctx, AddressBook{UserID: user.ID, Name: fmt.Sprintf("Book %d", i)})
				if err != nil {
					t.Fatal(err)
				}
				books[i] = book.ID
			}
			if _, err := s.Contacts.Upsert(ctx, Contact{AddressBookID: books[0], UID: "alice", ResourceName: "alice",
				RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:alice\r\nFN:Alice\r\nEND:VCARD\r\n", ETag: "v1"}); err != nil {
				t.Fatal(err)
			}
			path := fmt.Sprintf("/dav/addressbooks/%d/alice", books[0])
			if err := s.ACLEntries.SetACL(ctx, path, tc.acl); err != nil {
				t.Fatal(err)
			}
			contact, err := s.Contacts.GetByResourceName(ctx, books[0], "alice")
			if err != nil || contact == nil {
				t.Fatalf("read the contact: %v, %v", contact, err)
			}
			if err := tc.leave(s, contact, path, books[1]); err != nil {
				t.Fatalf("remove the contact from its name: %v", err)
			}

			page, err := s.Contacts.ListChangesAfter(ctx, books[0], SyncCursor{}, true, 10)
			if err != nil {
				t.Fatal(err)
			}
			if len(page.Removals) != 1 || page.Removals[0].ResourceName != "alice" {
				t.Fatalf("Removals = %+v, want alice's tombstone", page.Removals)
			}
			got := page.Removals[0].DenyingACL
			if len(got) != len(tc.want) {
				t.Fatalf("DenyingACL = %+v, want %+v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Errorf("DenyingACL[%d] = %+v, want %+v", i, got[i], tc.want[i])
				}
			}
		})
	}
}
