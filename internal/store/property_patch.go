package store

import (
	"context"
	"database/sql"
	"errors"
)

// PatchCalendarProperties writes calendarID's properties, and the dead
// property mutations at resourcePath, in one transaction once the lock
// preconditions and the ACL guard hold. base is the calendar state props
// were derived from: when another write has moved it since, the patch fails
// with ErrResourceStateChanged and writes nothing, so it neither reverts that
// write nor applies over a state the request's preconditions were not
// evaluated against.
func (s *Store) PatchCalendarProperties(ctx context.Context, calendarID int64, base CalendarPatchBase, props CalendarProperties, resourcePath string, dead []DeadPropertyMutation, lockPreconditions []LockPrecondition, acl *ACLGuard) error {
	if s == nil || s.Calendars == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, acl); err != nil {
			return err
		}
		current, err := s.Calendars.GetByID(ctx, calendarID)
		if err != nil {
			return err
		}
		if current == nil {
			return ErrNotFound
		}
		if !calendarPatchBaseHolds(base, current) {
			return ErrResourceStateChanged
		}
		if err := s.Calendars.UpdateProperties(ctx, calendarID, props); err != nil {
			return err
		}
		if s.DeadProperties != nil {
			return s.DeadProperties.Apply(ctx, resourcePath, dead)
		}
		return nil
	}

	tx, err := s.BeginTx(ctx, DeadPropertyQuotaTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// The UPDATE below is guarded by the name the request read, which a
	// rename committed after the names are read changes, so a name kept here
	// takes no naming lock and needs no second read.
	naming, _, err := renameNamingPathsTx(ctx, tx, CollectionKindCalendar, calendarCollectionLockPath(calendarID), props.Name)
	if err != nil {
		return err
	}
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, append(naming, resourcePath)...); err != nil {
		return err
	}
	if err := validateACLGuardTx(ctx, tx, acl); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE calendars SET name=$1, name_lang=$2, description=$3, description_lang=$4, timezone=$5, color=$6, updated_at=NOW() WHERE id=$7 AND name=$8 AND name_lang IS NOT DISTINCT FROM $9 AND description IS NOT DISTINCT FROM $10 AND description_lang IS NOT DISTINCT FROM $11 AND timezone IS NOT DISTINCT FROM $12 AND color IS NOT DISTINCT FROM $13 AND ($14::timestamptz IS NULL OR updated_at=$14)`,
		props.Name, props.NameLang, props.Description, props.DescriptionLang, props.Timezone, props.Color, calendarID,
		base.Properties.Name, base.Properties.NameLang, base.Properties.Description, base.Properties.DescriptionLang, base.Properties.Timezone, base.Properties.Color, base.UpdatedAt)
	if err != nil {
		return err
	}
	if err := requireGuardedCollectionUpdate(ctx, tx, result, "calendars", calendarID); err != nil {
		return err
	}
	if err := applyDeadPropertyMutationsTx(ctx, tx, resourcePath, dead); err != nil {
		return err
	}
	return tx.Commit()
}

// PatchAddressBookProperties is PatchCalendarProperties for an address book.
// The book keeps its name, the URL segment it answers at.
func (s *Store) PatchAddressBookProperties(ctx context.Context, addressBookID int64, base AddressBookPatchBase, props AddressBookProperties, resourcePath string, dead []DeadPropertyMutation, lockPreconditions []LockPrecondition, acl *ACLGuard) error {
	if s == nil || s.AddressBooks == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, acl); err != nil {
			return err
		}
		current, err := s.AddressBooks.GetByID(ctx, addressBookID)
		if err != nil {
			return err
		}
		if current == nil {
			return ErrNotFound
		}
		if !addressBookPatchBaseHolds(base, current) {
			return ErrResourceStateChanged
		}
		if err := s.AddressBooks.UpdateProperties(ctx, addressBookID, props); err != nil {
			return err
		}
		if s.DeadProperties != nil {
			return s.DeadProperties.Apply(ctx, resourcePath, dead)
		}
		return nil
	}

	tx, err := s.BeginTx(ctx, DeadPropertyQuotaTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, resourcePath); err != nil {
		return err
	}
	if err := validateACLGuardTx(ctx, tx, acl); err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE address_books SET display_name=$1, display_name_lang=$2, description=$3, description_lang=$4, updated_at=NOW() WHERE id=$5 AND display_name IS NOT DISTINCT FROM $6 AND display_name_lang IS NOT DISTINCT FROM $7 AND description IS NOT DISTINCT FROM $8 AND description_lang IS NOT DISTINCT FROM $9 AND ($10::timestamptz IS NULL OR updated_at=$10)`,
		props.DisplayName, props.DisplayNameLang, props.Description, props.DescriptionLang, addressBookID,
		base.Properties.DisplayName, base.Properties.DisplayNameLang, base.Properties.Description, base.Properties.DescriptionLang, base.UpdatedAt)
	if err != nil {
		return err
	}
	if err := requireGuardedCollectionUpdate(ctx, tx, result, "address_books", addressBookID); err != nil {
		return err
	}
	if err := applyDeadPropertyMutationsTx(ctx, tx, resourcePath, dead); err != nil {
		return err
	}
	return tx.Commit()
}

// calendarPatchBaseHolds reports whether current is still in the state base
// records, as PatchCalendarProperties' UPDATE guards it.
func calendarPatchBaseHolds(base CalendarPatchBase, current *Calendar) bool {
	read := base.Properties
	return current.Name == read.Name &&
		sameOptionalText(current.NameLang, read.NameLang) &&
		sameOptionalText(current.Description, read.Description) &&
		sameOptionalText(current.DescriptionLang, read.DescriptionLang) &&
		sameOptionalText(current.Timezone, read.Timezone) &&
		sameOptionalText(current.Color, read.Color) &&
		(base.UpdatedAt == nil || current.UpdatedAt.Equal(*base.UpdatedAt))
}

// addressBookPatchBaseHolds is calendarPatchBaseHolds for an address book.
func addressBookPatchBaseHolds(base AddressBookPatchBase, current *AddressBook) bool {
	read := base.Properties
	return sameOptionalText(current.DisplayName, read.DisplayName) &&
		sameOptionalText(current.DisplayNameLang, read.DisplayNameLang) &&
		sameOptionalText(current.Description, read.Description) &&
		sameOptionalText(current.DescriptionLang, read.DescriptionLang) &&
		(base.UpdatedAt == nil || current.UpdatedAt.Equal(*base.UpdatedAt))
}

// sameOptionalText is SQL's IS NOT DISTINCT FROM for two optional values.
func sameOptionalText(a, b *string) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func (s *Store) PatchObjectDeadProperties(ctx context.Context, kind string, collectionID int64, expected DAVResourceState, resourcePath string, dead []DeadPropertyMutation, lockPreconditions []LockPrecondition) error {
	if len(dead) == 0 {
		return nil
	}
	if s == nil || s.DeadProperties == nil {
		return ErrNotFound
	}
	if s.pool == nil {
		if err := validateLockPreconditionsFallback(ctx, s.Locks, lockPreconditions); err != nil {
			return err
		}
		if err := validateACLGuardFallback(ctx, s.ACLEntries, expected.ACL); err != nil {
			return err
		}
		switch kind {
		case CollectionKindCalendar:
			if s.Events == nil {
				return ErrNotFound
			}
			current, err := s.Events.GetByResourceName(ctx, collectionID, expected.ResourceName)
			if err != nil {
				return err
			}
			if !eventDAVStateMatches(expected, current) {
				return ErrResourceStateChanged
			}
		case CollectionKindAddressBook:
			if s.Contacts == nil {
				return ErrNotFound
			}
			current, err := s.Contacts.GetByResourceName(ctx, collectionID, expected.ResourceName)
			if err != nil {
				return err
			}
			if !contactDAVStateMatches(expected, current) {
				return ErrResourceStateChanged
			}
		default:
			return ErrNotFound
		}
		return s.DeadProperties.Apply(ctx, resourcePath, dead)
	}
	tx, err := s.BeginTx(ctx, DeadPropertyQuotaTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, resourcePath); err != nil {
		return err
	}
	if err := validateACLGuardTx(ctx, tx, expected.ACL); err != nil {
		return err
	}
	switch kind {
	case CollectionKindCalendar:
		current, err := selectEventTx(ctx, tx, `resource_name`, collectionID, expected.ResourceName)
		if err != nil {
			return err
		}
		if !eventDAVStateMatches(expected, current) {
			return ErrResourceStateChanged
		}
	case CollectionKindAddressBook:
		current, err := selectContactTx(ctx, tx, `resource_name`, collectionID, expected.ResourceName)
		if err != nil {
			return err
		}
		if !contactDAVStateMatches(expected, current) {
			return ErrResourceStateChanged
		}
	default:
		return ErrNotFound
	}
	if err := applyDeadPropertyMutationsTx(ctx, tx, resourcePath, dead); err != nil {
		return err
	}
	return tx.Commit()
}

func requireAffectedRow(result sql.Result) error {
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

// requireGuardedCollectionUpdate reports why an UPDATE of collection row id
// in table, guarded by the state the request read, changed no row:
// ErrNotFound when the row is gone, and ErrResourceStateChanged when another
// write has moved it since.
func requireGuardedCollectionUpdate(ctx context.Context, tx *sql.Tx, result sql.Result, table string, id int64) error {
	rows, err := result.RowsAffected()
	if err != nil || rows != 0 {
		return err
	}
	var present int
	if err := tx.QueryRowContext(ctx, `SELECT 1 FROM `+table+` WHERE id=$1`, id).Scan(&present); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	return ErrResourceStateChanged
}
