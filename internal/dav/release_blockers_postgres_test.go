package dav

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jw6ventures/calcard/internal/acl"
	"github.com/jw6ventures/calcard/internal/auth"
	"github.com/jw6ventures/calcard/internal/store"
)

func TestPostgres_ReleaseBlockerCardSyncACLRevocation(t *testing.T) {
	for _, objectOnly := range []bool{false, true} {
		for _, physicalDelete := range []bool{false, true} {
			t.Run(fmt.Sprintf("objectOnly=%t/delete=%t", objectOnly, physicalDelete), func(t *testing.T) {
				db := newDAVPostgresStore(t)
				ctx := t.Context()
				owner, err := db.Users.UpsertOAuthUser(ctx, "owner", "owner@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				guest, err := db.Users.UpsertOAuthUser(ctx, "guest", "guest@example.test", "", "")
				if err != nil {
					t.Fatal(err)
				}
				book, err := db.AddressBooks.Create(ctx, store.AddressBook{UserID: owner.ID, Name: "Review"})
				if err != nil {
					t.Fatal(err)
				}
				root := fmt.Sprintf("/dav/addressbooks/%d", book.ID)
				href := root + "/alice.vcf"
				_, err = db.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "alice", ResourceName: "alice", RawVCard: buildVCard("3.0", "UID:alice", "FN:Alice"), ETag: "one"})
				if err != nil {
					t.Fatal(err)
				}
				grantPaths := []string{root}
				if objectOnly {
					grantPaths = []string{root + "/alice", root + "/bob"}
					if _, err := db.Contacts.Upsert(ctx, store.Contact{AddressBookID: book.ID, UID: "bob", ResourceName: "bob", RawVCard: buildVCard("3.0", "UID:bob", "FN:Bob"), ETag: "bob"}); err != nil {
						t.Fatal(err)
					}
				}
				for _, grantPath := range grantPaths {
					if err := db.ACLEntries.SetACL(ctx, grantPath, []store.ACLEntry{{PrincipalHref: acl.PrincipalHref(guest.ID), IsGrant: true, Privilege: "read"}}); err != nil {
						t.Fatal(err)
					}
				}
				h := NewDavServer(Options{Store: db})
				report := func(token string) *httptest.ResponseRecorder {
					req := httptest.NewRequest("REPORT", root+"/", strings.NewReader(syncCollectionBody(token)))
					req.Header.Set("Depth", "0")
					req = req.WithContext(auth.WithUser(req.Context(), guest))
					rr := httptest.NewRecorder()
					if objectOnly {
						// Object-only grants cannot REPORT the collection; exercise its sync evaluator directly.
						current, err := db.AddressBooks.GetByID(ctx, book.ID)
						if err != nil {
							t.Fatal(err)
						}
						answer, err := h.addressBookSyncCollection(req.Context(), guest, current, acl.PrincipalHref(guest.ID), root, &reportRequest{SyncToken: token})
						if err != nil {
							writeReportError(rr, err)
						} else {
							h.writeReportAnswer(rr, req, "sync-collection", answer)
						}
					} else {
						h.ServeHTTP(rr, req)
					}
					return rr
				}
				initial := report("")
				if initial.Code != 207 || !strings.Contains(initial.Body.String(), href) {
					t.Fatalf("initial sync: %d %s", initial.Code, initial.Body.String())
				}
				book, err = db.AddressBooks.GetByID(ctx, book.ID)
				if err != nil {
					t.Fatal(err)
				}
				token := buildSyncToken("card", book.ID, book.UpdatedAt)
				if err := db.ACLEntries.SetACL(ctx, root+"/alice", []store.ACLEntry{{PrincipalHref: acl.PrincipalHref(guest.ID), IsGrant: false, Privilege: "read"}}); err != nil {
					t.Fatal(err)
				}
				if physicalDelete {
					contact, err := db.Contacts.GetByResourceName(ctx, book.ID, "alice")
					if err != nil {
						t.Fatal(err)
					}
					if err := db.DeleteContactAndState(ctx, book.ID, store.ContactDAVResourceState(contact), root+"/alice", nil); err != nil {
						t.Fatal(err)
					}
				}
				incremental := report(token)
				if physicalDelete && !objectOnly {
					if incremental.Code != 207 || !strings.Contains(incremental.Body.String(), href) || !strings.Contains(incremental.Body.String(), "404 Not Found") {
						t.Fatalf("missing deletion: %d %s", incremental.Code, incremental.Body.String())
					}
				} else {
					if incremental.Code != 403 || !strings.Contains(incremental.Body.String(), "valid-sync-token") {
						t.Fatalf("revoked contact must invalidate sync token: %d %s", incremental.Code, incremental.Body.String())
					}
					if strings.Contains(incremental.Body.String(), href) {
						t.Fatal("invalid-token response disclosed unreadable contact")
					}
				}

				full := report("")
				if full.Code != 207 || strings.Contains(full.Body.String(), href) {
					t.Fatalf("full reconciliation: %d %s", full.Code, full.Body.String())
				}
				book, err = db.AddressBooks.GetByID(ctx, book.ID)
				if err != nil {
					t.Fatal(err)
				}
				after := report(buildSyncToken("card", book.ID, book.UpdatedAt))
				if after.Code != 207 {
					t.Fatalf("fresh token rejected: %d %s", after.Code, after.Body.String())
				}

			})
		}
	}
}
