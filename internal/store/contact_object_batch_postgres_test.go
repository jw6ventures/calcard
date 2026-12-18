package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

type contactBatchFixture struct {
	s      *Store
	userID int64
	bookID int64
}

func newContactBatchFixture(t *testing.T) contactBatchFixture {
	t.Helper()
	s := newPostgresStore(t)
	user, err := s.Users.UpsertOAuthUser(t.Context(), "batch", "batch@example.test", "Batch", "Test")
	if err != nil {
		t.Fatalf("create user: %v", err)
	}
	book, err := s.AddressBooks.Create(t.Context(), AddressBook{UserID: user.ID, Name: "Batch"})
	if err != nil {
		t.Fatalf("create address book: %v", err)
	}
	return contactBatchFixture{s: s, userID: user.ID, bookID: book.ID}
}

func (f contactBatchFixture) write(uid string) ContactObjectWrite {
	body := "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + uid + "\r\nFN:" + uid + "\r\nEND:VCARD\r\n"
	return ContactObjectWrite{
		AddressBookID: f.bookID,
		UID:           uid,
		ResourceName:  uid,
		RawVCard:      body,
		ETag:          "etag-" + uid,
		StatePath:     f.memberPath(uid),
		LockPreconditions: []LockPrecondition{
			NewLockPrecondition(f.memberPath(uid)),
			NewLockPrecondition(addressBookCollectionLockPath(f.bookID)),
		},
	}
}

func (f contactBatchFixture) memberPath(name string) string {
	return MemberStatePath(addressBookCollectionLockPath(f.bookID), name)
}

func (f contactBatchFixture) lock(t *testing.T, resourcePath, depth string, expiresIn time.Duration) {
	t.Helper()
	if _, err := f.s.Locks.Create(t.Context(), Lock{
		Token: fmt.Sprintf("opaquelocktoken:%s-%d", strings.ReplaceAll(resourcePath, "/", "-"), time.Now().UnixNano()), ResourcePath: resourcePath, UserID: f.userID,
		LockScope: "exclusive", LockType: "write", Depth: depth, TimeoutSeconds: 3600, ExpiresAt: time.Now().Add(expiresIn),
	}); err != nil {
		t.Fatalf("lock %s: %v", resourcePath, err)
	}
}

func (f contactBatchFixture) stored(t *testing.T, uid string) bool {
	t.Helper()
	contact, err := f.s.Contacts.GetByUID(t.Context(), f.bookID, uid)
	if err != nil {
		t.Fatal(err)
	}
	return contact != nil
}

// A batch stores every card a single PutContactObject would, each with its own
// ETag, and moves the book's CTag once per card as separate writes do.
func TestPostgres_PutContactObjectsStoresEveryCardAsASingleWriteDoes(t *testing.T) {
	f := newContactBatchFixture(t)
	before, err := f.s.AddressBooks.GetByID(t.Context(), f.bookID)
	if err != nil {
		t.Fatal(err)
	}
	writes := []ContactObjectWrite{f.write("a"), f.write("b"), f.write("c")}
	outcomes, err := f.s.PutContactObjects(t.Context(), writes)
	if err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	if len(outcomes) != len(writes) {
		t.Fatalf("outcomes = %d, want %d", len(outcomes), len(writes))
	}
	for i, outcome := range outcomes {
		if outcome.Err != nil || outcome.Result == nil || !outcome.Result.Created || outcome.Result.Contact.ETag != writes[i].ETag {
			t.Errorf("outcome %d = %+v, want a created contact with its ETag", i, outcome)
		}
	}
	after, err := f.s.AddressBooks.GetByID(t.Context(), f.bookID)
	if err != nil {
		t.Fatal(err)
	}
	if after.CTag != before.CTag+int64(len(writes)) || !after.UpdatedAt.After(before.UpdatedAt) {
		t.Errorf("ctag %d -> %d, updated %s -> %s, want the ctag moved once per card", before.CTag, after.CTag, before.UpdatedAt, after.UpdatedAt)
	}
	page, err := f.s.Contacts.ListChangesAfter(t.Context(), f.bookID, SyncCursorAt(before.UpdatedAt), false, 100)
	if err != nil || len(page.Members) != len(writes) {
		t.Fatalf("sync changes after the batch = %+v, %v, want %d members", page, err, len(writes))
	}
}

// A write meets what the writes before it in the batch stored, as it would
// written after them on its own: a card the batch created can be replaced by a
// later write that expects it, and a later create of its name is refused as a
// changed state.
func TestPostgres_PutContactObjectsDecidesEachWriteAfterTheOnesBeforeIt(t *testing.T) {
	f := newContactBatchFixture(t)
	created := f.write("a")
	replacement := f.write("a")
	replacement.RawVCard = strings.Replace(replacement.RawVCard, "FN:a", "FN:Replaced", 1)
	replacement.ETag = "etag-replaced"
	replacement.ExpectedState = DAVResourceState{Exists: true, UID: "a", ResourceName: "a", ETag: created.ETag, RawData: created.RawVCard}
	sameName := f.write("b")
	sameName.ResourceName = "a"
	sameName.StatePath = f.memberPath("a")

	outcomes, err := f.s.PutContactObjects(t.Context(), []ContactObjectWrite{created, replacement, sameName})
	if err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	if outcomes[0].Err != nil || outcomes[0].Result == nil || !outcomes[0].Result.Created {
		t.Errorf("first write = %+v, want it created", outcomes[0])
	}
	if outcomes[1].Err != nil || outcomes[1].Result == nil || outcomes[1].Result.Created || outcomes[1].Result.Contact.ETag != replacement.ETag {
		t.Errorf("replacement = %+v, want the card the batch created replaced", outcomes[1])
	}
	if !errors.Is(outcomes[2].Err, ErrResourceStateChanged) {
		t.Errorf("create of a name the batch took error = %v, want ErrResourceStateChanged", outcomes[2].Err)
	}
	stored, err := f.s.Contacts.GetByUID(t.Context(), f.bookID, "a")
	if err != nil || stored == nil || stored.ETag != replacement.ETag {
		t.Errorf("stored contact = %+v, %v, want the replacement", stored, err)
	}
}

// A batch stores the columns a card's properties fill as a single write of the
// card does: its name, email and birthday, a birthday without a year among
// them, and none of them for a card without the property.
func TestPostgres_PutContactObjectsStoresTheCardColumnsASingleWriteDoes(t *testing.T) {
	f := newContactBatchFixture(t)
	single, err := f.s.AddressBooks.Create(t.Context(), AddressBook{UserID: f.userID, Name: "Single"})
	if err != nil {
		t.Fatal(err)
	}
	properties := map[string]string{
		"dated":    "EMAIL:dated@example.test\r\nBDAY:1985-04-12\r\n",
		"yearless": "BDAY:--0412\r\n",
		"plain":    "",
	}
	var writes []ContactObjectWrite
	for uid, lines := range properties {
		write := f.write(uid)
		write.RawVCard = strings.Replace(write.RawVCard, "END:VCARD", lines+"END:VCARD", 1)
		writes = append(writes, write)
		alone := write
		alone.AddressBookID = single.ID
		alone.StatePath = MemberStatePath(addressBookCollectionLockPath(single.ID), uid)
		alone.LockPreconditions = nil
		if _, err := f.s.PutContactObject(t.Context(), alone); err != nil {
			t.Fatalf("PutContactObject(%q): %v", uid, err)
		}
	}
	outcomes, err := f.s.PutContactObjects(t.Context(), writes)
	if err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	for i, outcome := range outcomes {
		if outcome.Err != nil {
			t.Fatalf("outcome %d error = %v", i, outcome.Err)
		}
	}
	for uid := range properties {
		batched, err := f.s.Contacts.GetByUID(t.Context(), f.bookID, uid)
		if err != nil || batched == nil {
			t.Fatalf("batched contact %q = %v, %v", uid, batched, err)
		}
		alone, err := f.s.Contacts.GetByUID(t.Context(), single.ID, uid)
		if err != nil || alone == nil {
			t.Fatalf("contact %q written alone = %v, %v", uid, alone, err)
		}
		if !equalPointee(batched.DisplayName, alone.DisplayName) || !equalPointee(batched.PrimaryEmail, alone.PrimaryEmail) || !equalPointee(batched.Birthday, alone.Birthday) {
			t.Errorf("contact %q batched holds name %v, email %v, birthday %v; written alone %v, %v, %v", uid,
				deref(batched.DisplayName), deref(batched.PrimaryEmail), deref(batched.Birthday),
				deref(alone.DisplayName), deref(alone.PrimaryEmail), deref(alone.Birthday))
		}
	}
}

func equalPointee[T comparable](a, b *T) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}

func deref[T any](p *T) any {
	if p == nil {
		return nil
	}
	return *p
}

// A card PostgreSQL cannot store costs that card and not the batch around it:
// the cards before and after it commit.
func TestPostgres_PutContactObjectsKeepsTheCardsAroundOneItRefuses(t *testing.T) {
	f := newContactBatchFixture(t)
	oversized := incompressibleText(4096)
	writes := []ContactObjectWrite{f.write("first"), f.write("second"), f.write(oversized), f.write("fourth"), f.write("fifth")}
	outcomes, err := f.s.PutContactObjects(t.Context(), writes)
	if err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	for i, outcome := range outcomes {
		if i == 2 {
			if !IsDataError(outcome.Err) {
				t.Errorf("outcome 2 error = %v, want a data error", outcome.Err)
			}
			continue
		}
		if outcome.Err != nil || outcome.Result == nil {
			t.Errorf("outcome %d = %+v, want stored", i, outcome)
		}
	}
	for _, uid := range []string{"first", "second", "fourth", "fifth"} {
		if !f.stored(t, uid) {
			t.Errorf("contact %q was lost with the refused card", uid)
		}
	}
	if f.stored(t, oversized) {
		t.Error("the refused card was stored")
	}
}

// A created contact starts with no ACL entries or dead properties of its own,
// as a created calendar object does, whether written alone, in a batch of
// creates, or in a batch that also replaces a contact: state left at its path
// by a resource no longer stored there is not the new contact's. A lock taken
// on the unmapped name is the lock-null resource the write maps, and stays. A
// replaced contact keeps the ACL entries and dead properties it has.
func TestPostgres_CreatedContactClearsLeftoverStateButKeepsItsLock(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx := t.Context()
	pool := f.s.Contacts.(*contactRepo).pool
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := pool.ExecContext(ctx, query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	seedState := func(name string) {
		exec(`INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege) VALUES ($1, '/dav/principals/99/', true, 'write')`, f.memberPath(name))
		exec(`INSERT INTO dav_dead_properties (resource_path, namespace_uri, local_name, inner_xml) VALUES ($1, 'urn:x', 'left', 'over')`, f.memberPath(name))
	}
	state := func(name string) (entries, properties, locks int) {
		t.Helper()
		if err := pool.QueryRowContext(ctx, `SELECT (SELECT count(*) FROM acl_entries WHERE resource_path = $1),
       (SELECT count(*) FROM dav_dead_properties WHERE resource_path = $1),
       (SELECT count(*) FROM locks WHERE resource_path = $1)`, f.memberPath(name)).Scan(&entries, &properties, &locks); err != nil {
			t.Fatalf("read state of %q: %v", name, err)
		}
		return entries, properties, locks
	}
	unlocked := func(uid string) ContactObjectWrite {
		write := f.write(uid)
		write.LockPreconditions = nil
		return write
	}

	replaced := unlocked("replaced")
	if _, err := f.s.PutContactObject(ctx, replaced); err != nil {
		t.Fatal(err)
	}
	replacement := unlocked("replaced")
	replacement.RawVCard = strings.Replace(replacement.RawVCard, "FN:replaced", "FN:Replacement", 1)
	replacement.ETag = "etag-replacement"
	replacement.ExpectedState = DAVResourceState{Exists: true, UID: "replaced", ResourceName: "replaced", ETag: replaced.ETag, RawData: replaced.RawVCard}
	seedState("replaced")

	created := []string{"single", "batched-a", "batched-b", "mixed-a", "mixed-b"}
	for _, name := range created {
		seedState(name)
		exec(`INSERT INTO locks (token, resource_path, user_id, depth, expires_at) VALUES ($1, $2, $3, '0', NOW() + INTERVAL '1 hour')`,
			"opaquelocktoken:"+name, f.memberPath(name), f.userID)
	}

	if _, err := f.s.PutContactObject(ctx, unlocked("single")); err != nil {
		t.Fatalf("PutContactObject: %v", err)
	}
	for _, batch := range [][]ContactObjectWrite{
		{unlocked("batched-a"), unlocked("batched-b")},
		{unlocked("mixed-a"), replacement, unlocked("mixed-b")},
	} {
		outcomes, err := f.s.PutContactObjects(ctx, batch)
		if err != nil {
			t.Fatalf("PutContactObjects: %v", err)
		}
		for i, outcome := range outcomes {
			if outcome.Err != nil {
				t.Fatalf("write %q error = %v", batch[i].UID, outcome.Err)
			}
		}
	}

	for _, name := range created {
		if !f.stored(t, name) {
			t.Errorf("%s: not created", name)
		}
		entries, properties, locks := state(name)
		if entries != 0 || properties != 0 {
			t.Errorf("%s: the created contact kept %d ACL entries and %d dead properties left at its path", name, entries, properties)
		}
		if locks != 1 {
			t.Errorf("%s: the created contact's lock-null lock is gone (%d locks)", name, locks)
		}
	}
	if entries, properties, _ := state("replaced"); entries != 1 || properties != 1 {
		t.Errorf("the replaced contact kept %d ACL entries and %d dead properties, want its 1 and 1", entries, properties)
	}
	if stored, err := f.s.Contacts.GetByUID(ctx, f.bookID, "replaced"); err != nil || stored == nil || stored.ETag != replacement.ETag {
		t.Errorf("replaced contact = %+v, %v, want the replacement", stored, err)
	}
}

// A card whose write relies on the state of a resource, as an If header that
// matched an entity tag does, is refused with ErrLockTokenWithdrawn once that
// state has changed, as a single write of it is; the cards around it, and one
// relying on a state that holds, are stored.
func TestPostgres_PutContactObjectsRefusesACardWhosePinnedStateChanged(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx := t.Context()
	if _, err := f.s.PutContactObject(ctx, f.write("pinned")); err != nil {
		t.Fatal(err)
	}
	pinning := func(uid, etag string) ContactObjectWrite {
		write := f.write(uid)
		write.LockPreconditions = append(write.LockPreconditions,
			LockPrecondition{ResourcePath: f.memberPath("pinned"), ReadOnly: true, StatePin: &ResourceStatePin{ETag: etag}})
		return write
	}
	stale := pinning("stale", "etag-before")
	if _, err := f.s.PutContactObject(ctx, stale); !errors.Is(err, ErrLockTokenWithdrawn) {
		t.Fatalf("single write relying on a changed state error = %v, want ErrLockTokenWithdrawn", err)
	}

	outcomes, err := f.s.PutContactObjects(ctx, []ContactObjectWrite{f.write("before"), stale, pinning("holding", "etag-pinned"), f.write("after")})
	if err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	if !errors.Is(outcomes[1].Err, ErrLockTokenWithdrawn) {
		t.Errorf("card relying on a changed state error = %v, want ErrLockTokenWithdrawn", outcomes[1].Err)
	}
	for _, i := range []int{0, 2, 3} {
		if outcomes[i].Err != nil || outcomes[i].Result == nil {
			t.Errorf("outcome %d = %+v, want stored", i, outcomes[i])
		}
	}
	if f.stored(t, "stale") {
		t.Error("the card relying on a changed state was stored")
	}
}

// A write that relies on the state of a resource meets that state as the
// writes before it in the batch left it, as a single write made after them
// would: a pin on an entity tag an earlier write replaced, or on the book's
// version an earlier write moved, refuses it with ErrLockTokenWithdrawn, and a
// guard on ACL entries an earlier create cleared refuses it with
// ErrResourceStateChanged, whether or not the two could be created together.
// The writes before it are stored. A pin that a later create would break
// still holds for the write ahead of that create, which is not stored behind
// it.
func TestPostgres_PutContactObjectsChecksEachWritesStateAfterTheWritesBeforeIt(t *testing.T) {
	pinned := func(f contactBatchFixture, uid, resourcePath string, pin ResourceStatePin) ContactObjectWrite {
		write := f.write(uid)
		write.LockPreconditions = append(write.LockPreconditions, LockPrecondition{ResourcePath: resourcePath, ReadOnly: true, StatePin: &pin})
		return write
	}
	for name, tc := range map[string]struct {
		batch func(t *testing.T, f contactBatchFixture) []ContactObjectWrite
		// refused is the write refused with want, -1 for none.
		refused int
		want    error
	}{
		"entity tag an earlier write replaced": {
			batch: func(t *testing.T, f contactBatchFixture) []ContactObjectWrite {
				original := f.write("a")
				if _, err := f.s.PutContactObject(t.Context(), original); err != nil {
					t.Fatal(err)
				}
				replacement := f.write("a")
				replacement.RawVCard = strings.Replace(replacement.RawVCard, "FN:a", "FN:Replaced", 1)
				replacement.ETag = "etag-replaced"
				replacement.ExpectedState = DAVResourceState{Exists: true, UID: "a", ResourceName: "a", ETag: original.ETag, RawData: original.RawVCard}
				return []ContactObjectWrite{replacement, pinned(f, "b", f.memberPath("a"), ResourceStatePin{ETag: original.ETag})}
			},
			refused: 1,
			want:    ErrLockTokenWithdrawn,
		},
		"book version an earlier write moved": {
			batch: func(t *testing.T, f contactBatchFixture) []ContactObjectWrite {
				book, err := f.s.AddressBooks.GetByID(t.Context(), f.bookID)
				if err != nil {
					t.Fatal(err)
				}
				return []ContactObjectWrite{f.write("x"), f.write("y"), pinned(f, "z", addressBookCollectionLockPath(f.bookID), ResourceStatePin{UpdatedAt: book.UpdatedAt})}
			},
			refused: 2,
			want:    ErrLockTokenWithdrawn,
		},
		"ACL entries an earlier create cleared": {
			batch: func(t *testing.T, f contactBatchFixture) []ContactObjectWrite {
				ctx := t.Context()
				path := f.memberPath("c")
				if err := f.s.ACLEntries.SetACL(ctx, path, []ACLEntry{{PrincipalHref: "/dav/principals/99/", IsGrant: true, Privilege: "read"}}); err != nil {
					t.Fatal(err)
				}
				entries, err := f.s.ACLEntries.ListByResources(ctx, []string{path})
				if err != nil {
					t.Fatal(err)
				}
				created := f.write("c")
				update := f.write("c")
				update.RawVCard = strings.Replace(update.RawVCard, "FN:c", "FN:Updated", 1)
				update.ETag = "etag-updated"
				update.ExpectedState = DAVResourceState{Exists: true, UID: "c", ResourceName: "c", ETag: created.ETag, RawData: created.RawVCard, ACL: NewACLGuard([]string{path}, entries)}
				return []ContactObjectWrite{created, update}
			},
			refused: 1,
			want:    ErrResourceStateChanged,
		},
		"ACL entries an earlier create of another contact cleared": {
			batch: func(t *testing.T, f contactBatchFixture) []ContactObjectWrite {
				ctx := t.Context()
				path := f.memberPath("a")
				if err := f.s.ACLEntries.SetACL(ctx, path, []ACLEntry{{PrincipalHref: "/dav/principals/99/", IsGrant: true, Privilege: "read"}}); err != nil {
					t.Fatal(err)
				}
				entries, err := f.s.ACLEntries.ListByResources(ctx, []string{path})
				if err != nil {
					t.Fatal(err)
				}
				guarded := f.write("b")
				guarded.ExpectedState.ACL = NewACLGuard([]string{path}, entries)
				return []ContactObjectWrite{f.write("a"), guarded, f.write("c")}
			},
			refused: 1,
			want:    ErrResourceStateChanged,
		},
		"a pin a later create breaks": {
			batch: func(t *testing.T, f contactBatchFixture) []ContactObjectWrite {
				return []ContactObjectWrite{pinned(f, "p", f.memberPath("q"), ResourceStatePin{NotETags: []string{"etag-q"}}), f.write("q"), f.write("r")}
			},
			refused: -1,
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newContactBatchFixture(t)
			batch := tc.batch(t, f)
			outcomes, err := f.s.PutContactObjects(t.Context(), batch)
			if err != nil {
				t.Fatalf("PutContactObjects: %v", err)
			}
			for i, outcome := range outcomes {
				if i == tc.refused {
					if !errors.Is(outcome.Err, tc.want) {
						t.Errorf("write %d error = %v, want %v", i, outcome.Err, tc.want)
					}
					continue
				}
				if outcome.Err != nil || outcome.Result == nil {
					t.Errorf("write %d = %+v, want stored", i, outcome)
				}
			}
			for i, write := range batch {
				stored, err := f.s.Contacts.GetByUID(t.Context(), f.bookID, write.UID)
				if err != nil {
					t.Fatal(err)
				}
				if holds := stored != nil && stored.ETag == write.ETag; holds != (i != tc.refused) {
					t.Errorf("contact %q = %+v, want write %d stored: %t", write.UID, stored, i, i != tc.refused)
				}
			}
		})
	}
}

// A write decided on a contact's metadata, without its body, pins the body by
// the contact's ETag, ID and modification date: it replaces the contact while
// they hold, and is refused as a changed state once another write has replaced
// the contact, even one that kept its entity tag.
func TestPostgres_PutContactObjectsReplacesAContactDecidedWithoutItsBody(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx := t.Context()
	large := f.write("large")
	large.RawVCard = strings.Replace(large.RawVCard, "END:VCARD", "NOTE:"+strings.Repeat("x", 1<<20)+"\r\nEND:VCARD", 1)
	for _, write := range []ContactObjectWrite{large, f.write("changed")} {
		if _, err := f.s.PutContactObject(ctx, write); err != nil {
			t.Fatal(err)
		}
	}
	read, err := f.s.Contacts.ListMetadataByUIDs(ctx, f.bookID, []string{"large", "changed"})
	if err != nil || len(read) != 2 {
		t.Fatalf("ListMetadataByUIDs = %+v, %v", read, err)
	}
	decided := map[string]DAVResourceState{}
	for i := range read {
		state := ContactDAVResourceState(&read[i])
		if !state.BodyUnread || state.RawData != "" {
			t.Fatalf("state of %q read without its body = %+v, want it BodyUnread", read[i].UID, state)
		}
		decided[read[i].UID] = state
	}
	stored, err := f.s.Contacts.GetByUID(ctx, f.bookID, "changed")
	if err != nil {
		t.Fatal(err)
	}
	concurrent := f.write("changed")
	concurrent.RawVCard = strings.Replace(concurrent.RawVCard, "FN:changed", "FN:Concurrent", 1)
	concurrent.ExpectedState = ContactDAVResourceState(stored)
	if _, err := f.s.PutContactObject(ctx, concurrent); err != nil {
		t.Fatal(err)
	}

	replace := func(uid string) ContactObjectWrite {
		write := f.write(uid)
		write.RawVCard = strings.Replace(write.RawVCard, "FN:"+uid, "FN:Small", 1)
		write.ETag = "etag-small-" + uid
		write.ExpectedState = decided[uid]
		return write
	}
	outcomes, err := f.s.PutContactObjects(ctx, []ContactObjectWrite{replace("large"), replace("changed")})
	if err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	if outcomes[0].Err != nil || outcomes[0].Result == nil || outcomes[0].Result.Contact.ETag != "etag-small-large" {
		t.Errorf("replacement of a contact unchanged since its read = %+v, want it stored", outcomes[0])
	}
	if !errors.Is(outcomes[1].Err, ErrResourceStateChanged) {
		t.Errorf("replacement of a contact changed since its read error = %v, want ErrResourceStateChanged", outcomes[1].Err)
	}
	if kept, err := f.s.Contacts.GetByUID(ctx, f.bookID, "changed"); err != nil || kept == nil || !strings.Contains(kept.RawVCard, "FN:Concurrent") {
		t.Errorf("contact changed since its read = %+v, %v, want the concurrent write kept", kept, err)
	}
}

// The rows a batch locks carry a stored body only under the name of a write
// whose expected state compares it: a write pinning its contact without the
// body, or meeting a contact by its UID alone, fetches none.
func TestPostgres_ContactBatchRowsReadOnlyTheBodiesAWriteCompares(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx := t.Context()
	note := "NOTE:" + strings.Repeat("x", 256<<10) + "\r\nEND:VCARD"
	bodies := map[string]string{}
	for _, uid := range []string{"pinned", "compared", "held"} {
		write := f.write(uid)
		write.RawVCard = strings.Replace(write.RawVCard, "END:VCARD", note, 1)
		if _, err := f.s.PutContactObject(ctx, write); err != nil {
			t.Fatal(err)
		}
		bodies[uid] = write.RawVCard
	}
	read, err := f.s.Contacts.ListMetadataByUIDs(ctx, f.bookID, []string{"pinned"})
	if err != nil || len(read) != 1 {
		t.Fatalf("ListMetadataByUIDs = %+v, %v", read, err)
	}
	writes := []ContactObjectWrite{
		{AddressBookID: f.bookID, UID: "pinned", ResourceName: "pinned", ExpectedState: ContactDAVResourceState(&read[0])},
		{AddressBookID: f.bookID, UID: "compared", ResourceName: "compared",
			ExpectedState: DAVResourceState{Exists: true, UID: "compared", ResourceName: "compared", ETag: "etag-compared", RawData: bodies["compared"]}},
		{AddressBookID: f.bookID, UID: "held", ResourceName: "elsewhere"},
	}
	tx, err := f.s.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	rows, err := lockContactBatchRowsTx(ctx, tx, f.bookID, writes)
	if err != nil {
		t.Fatalf("lockContactBatchRowsTx: %v", err)
	}
	for name, row := range map[string]*Contact{"pinned": rows.byName["pinned"], "compared": rows.byName["compared"], "held": rows.byUIDs["held"]} {
		if row == nil {
			t.Fatalf("row of %q not locked", name)
		}
		want := ""
		if name == "compared" {
			want = bodies[name]
		}
		if row.RawVCard != want {
			t.Errorf("row of %q carries %d octets of body, want %d", name, len(row.RawVCard), len(want))
		}
	}
}

// Each card meets the locks a DAV PUT of it would: an active lock on the card
// or on its book at any depth refuses a card it would create there, a
// depth-0 lock on the book leaves an existing card writable, and an expired
// lock refuses nothing. A refused card leaves the batch around it intact.
func TestPostgres_PutContactObjectsRefusesCardsDAVWouldFindLocked(t *testing.T) {
	f := newContactBatchFixture(t)
	if _, err := f.s.PutContactObject(t.Context(), f.write("existing")); err != nil {
		t.Fatal(err)
	}
	f.lock(t, f.memberPath("locked"), "0", time.Hour)
	f.lock(t, f.memberPath("lapsed"), "0", -time.Minute)

	update := f.write("existing")
	update.RawVCard = strings.Replace(update.RawVCard, "FN:existing", "FN:Renamed", 1)
	update.ETag = "etag-renamed"
	update.ExpectedState = DAVResourceState{Exists: true, UID: "existing", ResourceName: "existing", ETag: "etag-existing", RawData: f.write("existing").RawVCard}
	update.LockPreconditions = update.LockPreconditions[:1]
	f.lock(t, addressBookCollectionLockPath(f.bookID), "0", time.Hour)

	outcomes, err := f.s.PutContactObjects(t.Context(), []ContactObjectWrite{f.write("locked"), f.write("lapsed"), update, f.write("after")})
	if err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	if !errors.Is(outcomes[0].Err, ErrLockConflict) {
		t.Errorf("locked card error = %v, want ErrLockConflict", outcomes[0].Err)
	}
	if !errors.Is(outcomes[1].Err, ErrLockConflict) {
		t.Errorf("card created in a book locked at depth 0 error = %v, want ErrLockConflict", outcomes[1].Err)
	}
	if outcomes[2].Err != nil {
		t.Errorf("update of a card under a depth-0 book lock error = %v, want it stored", outcomes[2].Err)
	}
	if !errors.Is(outcomes[3].Err, ErrLockConflict) {
		t.Errorf("card created in a locked book error = %v, want ErrLockConflict", outcomes[3].Err)
	}
	if f.stored(t, "locked") || f.stored(t, "lapsed") || f.stored(t, "after") {
		t.Error("a refused card was stored")
	}
}

func TestPostgres_PutContactObjectsIgnoresAnExpiredLock(t *testing.T) {
	f := newContactBatchFixture(t)
	f.lock(t, f.memberPath("lapsed"), "0", -time.Minute)
	f.lock(t, addressBookCollectionLockPath(f.bookID), "infinity", -time.Minute)
	outcomes, err := f.s.PutContactObjects(t.Context(), []ContactObjectWrite{f.write("lapsed"), f.write("other")})
	if err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	for i, outcome := range outcomes {
		if outcome.Err != nil {
			t.Errorf("outcome %d error = %v, want stored", i, outcome.Err)
		}
	}
}

// A batch waits for the identity locks it needs in one sorted order, as every
// DAV write does, so it cannot hold one that a writer needing an earlier one
// is waiting on. The batch is made to stop at the name lock of its second
// card; a writer taking the UID lock of its first card then has to get it.
func TestPostgres_PutContactObjectsTakesIdentityLocksInSortedOrder(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	holder, err := f.s.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer holder.Rollback()
	nameKey := fmt.Sprintf("contact-object:%d:name:zname", f.bookID)
	uidKey := fmt.Sprintf("contact-object:%d:uid:a", f.bookID)
	if _, err := holder.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext($1))`, nameKey); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := f.s.PutContactObjects(ctx, []ContactObjectWrite{f.write("a"), f.write("zname")})
		done <- err
	}()
	waitForAdvisoryWaiter(t, ctx, f.s)

	probeCtx, probeCancel := context.WithTimeout(ctx, 5*time.Second)
	defer probeCancel()
	if _, err := holder.ExecContext(probeCtx, `SELECT pg_advisory_xact_lock(hashtext($1))`, uidKey); err != nil {
		t.Fatalf("a writer taking %q while the batch waits for %q: %v; the batch holds a later lock than the one it waits on", uidKey, nameKey, err)
	}
	if err := holder.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatalf("PutContactObjects: %v", err)
	}
	if !f.stored(t, "a") || !f.stored(t, "zname") {
		t.Error("the batch did not store both cards")
	}
}

func waitForAdvisoryWaiter(t *testing.T, ctx context.Context, s *Store) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		var waiting int
		const query = `SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a USING (pid)
WHERE l.locktype = 'advisory' AND NOT l.granted AND a.application_name = current_setting('application_name')`
		if err := s.Contacts.(*contactRepo).pool.QueryRowContext(ctx, query).Scan(&waiting); err != nil {
			t.Fatal(err)
		}
		if waiting > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("the batch never waited for the held lock")
}

// incompressibleText is n octets PostgreSQL cannot compress below its btree
// entry limit, as a real value of that length would be.
func incompressibleText(n int) string {
	var b strings.Builder
	seed := sha256.Sum256([]byte("calcard"))
	for b.Len() < n {
		b.WriteString(hex.EncodeToString(seed[:]))
		seed = sha256.Sum256(seed[:])
	}
	return b.String()[:n]
}

// Deleting an address book removes the state stored at its paths with it: the
// ACL entries, dead properties and lock rows of the book and of its contacts,
// as deleting a calendar does, and nothing stored at another book's paths.
func TestPostgres_DeleteAddressBookRemovesTheStateAtItsPaths(t *testing.T) {
	f := newContactBatchFixture(t)
	ctx := t.Context()
	other, err := f.s.AddressBooks.Create(ctx, AddressBook{UserID: f.userID, Name: "Other"})
	if err != nil {
		t.Fatal(err)
	}
	book := addressBookCollectionLockPath(f.bookID)
	member := f.memberPath("a")
	otherBook := addressBookCollectionLockPath(other.ID)
	if _, err := f.s.PutContactObject(ctx, f.write("a")); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{book, member, otherBook} {
		if err := f.s.ACLEntries.SetACL(ctx, path, []ACLEntry{{PrincipalHref: "/dav/principals/9/", IsGrant: true, Privilege: "read"}}); err != nil {
			t.Fatal(err)
		}
		if err := f.s.DeadProperties.Apply(ctx, path, []DeadPropertyMutation{{NamespaceURI: "urn:test", LocalName: "note", InnerXML: "kept"}}); err != nil {
			t.Fatal(err)
		}
	}
	f.lock(t, member, "0", -time.Minute)
	f.lock(t, book, "0", -time.Minute)
	f.lock(t, otherBook, "0", time.Hour)

	if err := f.s.DeleteAddressBookAndState(ctx, f.userID, f.bookID, []LockPrecondition{NewLockPrecondition(book)}); err != nil {
		t.Fatalf("DeleteAddressBookAndState: %v", err)
	}
	for _, path := range []string{book, member} {
		entries, err := f.s.ACLEntries.ListByResource(ctx, path)
		properties, propErr := f.s.DeadProperties.ListByResources(ctx, []string{path})
		var locks int
		lockErr := f.s.Contacts.(*contactRepo).pool.QueryRowContext(ctx, `SELECT count(*) FROM locks WHERE resource_path=$1`, path).Scan(&locks)
		if err != nil || propErr != nil || lockErr != nil {
			t.Fatal(err, propErr, lockErr)
		}
		if len(entries) != 0 || len(properties) != 0 || locks != 0 {
			t.Errorf("left at %s: %d ACL entries, %d dead properties, %d lock rows", path, len(entries), len(properties), locks)
		}
	}
	entries, _ := f.s.ACLEntries.ListByResource(ctx, otherBook)
	properties, _ := f.s.DeadProperties.ListByResources(ctx, []string{otherBook})
	locks, _ := f.s.Locks.ListByResources(ctx, []string{otherBook})
	if len(entries) != 1 || len(properties) != 1 || len(locks) != 1 {
		t.Errorf("another book's state = %d ACL entries, %d dead properties, %d locks, want 1 each", len(entries), len(properties), len(locks))
	}
}

// A batch holds one subtransaction ID per write, and PostgreSQL caches 64 per
// backend, so the store refuses a batch past its bound and stores nothing of
// it, while a batch of exactly the bound is stored whole.
func TestPostgres_PutContactObjectsRefusesABatchPastTheSubtransactionBound(t *testing.T) {
	f := newContactBatchFixture(t)
	batch := func(n int) []ContactObjectWrite {
		writes := make([]ContactObjectWrite, n)
		for i := range writes {
			writes[i] = f.write(fmt.Sprintf("card-%03d", i))
		}
		return writes
	}
	if MaxContactObjectBatch >= 64 {
		t.Fatalf("MaxContactObjectBatch = %d, want fewer than the 64 subtransaction IDs a backend caches", MaxContactObjectBatch)
	}
	if outcomes, err := f.s.PutContactObjects(t.Context(), batch(MaxContactObjectBatch+1)); !errors.Is(err, ErrContactBatchTooLarge) || outcomes != nil {
		t.Fatalf("PutContactObjects over the bound = %v, %v, want ErrContactBatchTooLarge", outcomes, err)
	}
	if f.stored(t, "card-000") {
		t.Error("a refused batch stored a card")
	}
	outcomes, err := f.s.PutContactObjects(t.Context(), batch(MaxContactObjectBatch))
	if err != nil {
		t.Fatalf("PutContactObjects at the bound: %v", err)
	}
	for i, outcome := range outcomes {
		if outcome.Err != nil {
			t.Errorf("outcome %d error = %v", i, outcome.Err)
		}
	}
	if !f.stored(t, fmt.Sprintf("card-%03d", MaxContactObjectBatch-1)) {
		t.Error("the batch at the bound was not stored whole")
	}
}
