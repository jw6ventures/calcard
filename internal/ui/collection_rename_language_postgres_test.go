package ui

import (
	"fmt"
	"net/url"
	"testing"

	"github.com/jw6ventures/calcard/internal/store"
)

// Renaming a calendar or an address book in the web UI gives it a name in no
// stated language, so the one a client set the old name in is dropped.
func TestPostgres_UIRenameClearsTheLanguageOfTheName(t *testing.T) {
	name, lang := "Arbeit", "de"

	t.Run("calendar", func(t *testing.T) {
		f := newUIEventFixture(t)
		if err := f.database.Calendars.UpdateProperties(t.Context(), f.mine.ID, store.CalendarProperties{Name: name, NameLang: &lang}); err != nil {
			t.Fatal(err)
		}
		rr := f.serveCalendar(f.handler.RenameCalendar, map[string]string{"id": fmt.Sprint(f.mine.ID)}, url.Values{"name": {"Work"}})
		if message := flashedErrorOf(rr); message != "" {
			t.Fatalf("rename refused: %q", message)
		}
		got, err := f.database.Calendars.GetByID(t.Context(), f.mine.ID)
		if err != nil || got.Name != "Work" || got.NameLang != nil {
			t.Errorf("calendar = %+v, %v; want it named Work in no language", got, err)
		}
	})

	t.Run("address book", func(t *testing.T) {
		f := newContactLockFixture(t)
		if err := f.database.AddressBooks.UpdateProperties(t.Context(), f.fromBook, store.AddressBookProperties{DisplayName: &name, DisplayNameLang: &lang}); err != nil {
			t.Fatal(err)
		}
		rr := f.post(f.handler.RenameAddressBook, f.fromBook, "", url.Values{"name": {"People"}})
		if f.flash(rr, "status") != "addressbook_renamed" {
			t.Fatalf("rename refused: %q", f.flash(rr, "error"))
		}
		if got := f.book(f.fromBook); got.Label() != "People" || got.DisplayNameLang != nil {
			t.Errorf("address book = %+v, want it labelled People in no language", got)
		}
	})
}
