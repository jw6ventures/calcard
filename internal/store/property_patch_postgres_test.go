package store

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// A collection property patch writes back the properties it read, so it
// fails over a property write committed after that read rather than revert
// it. A member write moves the collection's updated_at but none of those
// properties, so it fails only a patch pinned to the updated_at the request's
// preconditions were evaluated against; an unpinned patch commits over it.
func TestPostgres_CollectionPropertyPatchFailsOverPropertyWritesOnly(t *testing.T) {
	ctx := context.Background()
	type collection struct {
		// read returns the collection's updated_at and, as patch takes it,
		// the base the stored state gives.
		read func(f *lockStateFixture, id int64) (time.Time, any)
		// patch writes label over base, pinned to its updated_at when pin.
		patch func(f *lockStateFixture, id int64, base any, pin *time.Time, label string) error
		// member writes a member named name into the collection.
		member func(f *lockStateFixture, id int64, name string) error
		label  func(f *lockStateFixture, id int64) string
		create func(f *lockStateFixture) int64
	}
	collections := map[string]collection{
		"calendar": {
			create: func(f *lockStateFixture) int64 { return f.calendar },
			read: func(f *lockStateFixture, id int64) (time.Time, any) {
				cal, err := f.base.Calendars.GetByID(ctx, id)
				if err != nil || cal == nil {
					f.t.Fatalf("read calendar %d: %v", id, err)
				}
				return cal.UpdatedAt, cal.Properties()
			},
			patch: func(f *lockStateFixture, id int64, base any, pin *time.Time, label string) error {
				props := base.(CalendarProperties)
				patched := props
				patched.Description = &label
				return f.base.PatchCalendarProperties(ctx, id, CalendarPatchBase{Properties: props, UpdatedAt: pin}, patched, calendarCollectionLockPath(id), nil, nil, nil)
			},
			member: func(f *lockStateFixture, id int64, name string) error {
				_, err := f.base.Events.Upsert(ctx, Event{CalendarID: id, UID: name, ResourceName: name, RawICAL: postgresCalendarObject(name, name), ETag: "etag-" + name})
				return err
			},
			label: func(f *lockStateFixture, id int64) string {
				cal, err := f.base.Calendars.GetByID(ctx, id)
				if err != nil || cal == nil || cal.Description == nil {
					return fmt.Sprintf("<%v, %v>", cal, err)
				}
				return *cal.Description
			},
		},
		"address book": {
			create: func(f *lockStateFixture) int64 {
				book, err := f.base.AddressBooks.Create(ctx, AddressBook{UserID: f.userID, Name: "People"})
				if err != nil {
					f.t.Fatal(err)
				}
				return book.ID
			},
			read: func(f *lockStateFixture, id int64) (time.Time, any) {
				book, err := f.base.AddressBooks.GetByID(ctx, id)
				if err != nil || book == nil {
					f.t.Fatalf("read address book %d: %v", id, err)
				}
				return book.UpdatedAt, AddressBookPatchBase{Properties: book.Properties()}
			},
			patch: func(f *lockStateFixture, id int64, base any, pin *time.Time, label string) error {
				read := base.(AddressBookPatchBase)
				read.UpdatedAt = pin
				return f.base.PatchAddressBookProperties(ctx, id, read, AddressBookProperties{DisplayName: &label, Description: read.Properties.Description}, addressBookCollectionLockPath(id), nil, nil, nil)
			},
			member: func(f *lockStateFixture, id int64, name string) error {
				_, err := f.base.Contacts.Upsert(ctx, Contact{AddressBookID: id, UID: name, ResourceName: name, RawVCard: "BEGIN:VCARD\r\nVERSION:3.0\r\nUID:" + name + "\r\nFN:" + name + "\r\nEND:VCARD\r\n", ETag: "etag-" + name})
				return err
			},
			label: func(f *lockStateFixture, id int64) string {
				return mustAddressBook(f, id).Label()
			},
		},
	}
	for name, c := range collections {
		t.Run(name, func(t *testing.T) {
			f := newLockStateFixture(t)
			id := c.create(f)

			updatedAt, base := c.read(f, id)
			if err := c.member(f, id, "a"); err != nil {
				t.Fatal(err)
			}
			if moved, _ := c.read(f, id); !moved.After(updatedAt) {
				t.Fatalf("a member write left updated_at at %v, want it moved past %v", moved, updatedAt)
			}
			if err := c.patch(f, id, base, nil, "after a member write"); err != nil {
				t.Fatalf("unpinned patch over a member write = %v, want it written", err)
			}
			if got := c.label(f, id); got != "after a member write" {
				t.Fatalf("label = %q, want the unpinned patch's", got)
			}

			updatedAt, base = c.read(f, id)
			if err := c.member(f, id, "b"); err != nil {
				t.Fatal(err)
			}
			if err := c.patch(f, id, base, &updatedAt, "pinned"); !errors.Is(err, ErrResourceStateChanged) {
				t.Fatalf("pinned patch over a member write = %v, want ErrResourceStateChanged", err)
			}

			_, base = c.read(f, id)
			_, current := c.read(f, id)
			if err := c.patch(f, id, current, nil, "concurrent"); err != nil {
				t.Fatal(err)
			}
			if err := c.patch(f, id, base, nil, "stale"); !errors.Is(err, ErrResourceStateChanged) {
				t.Fatalf("patch over a property write = %v, want ErrResourceStateChanged", err)
			}
			if got := c.label(f, id); got != "concurrent" {
				t.Fatalf("label = %q, want the property write the stale patch failed over", got)
			}
		})
	}
}

func mustAddressBook(f *lockStateFixture, id int64) *AddressBook {
	f.t.Helper()
	book, err := f.base.AddressBooks.GetByID(context.Background(), id)
	if err != nil || book == nil {
		f.t.Fatalf("read address book %d: %v", id, err)
	}
	return book
}
