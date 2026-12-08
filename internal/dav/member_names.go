package dav

import (
	"net/http"

	"github.com/jw6ventures/calcard/internal/store"
)

// storableMemberName reports whether a write may store an object as name:
// one store.ValidMemberName accepts, which as a unique index key PostgreSQL
// bounds in size.
func storableMemberName(name string) bool {
	return store.ValidMemberName(name) && len(name) <= store.MaxIdentifierOctets
}

// refusedMemberName refuses a request that would write the state of a member
// target names by a name store.ValidMemberName refuses, as a PUT of that name
// is refused, and reports whether it did. Such a member's state path names its
// collection, or that collection's parent, once cleaned, so a lock, ACL entry
// or dead property kept there would be read as theirs or not at all. A member
// stored under such a name before can still be read, copied or moved to a
// name the server accepts, or deleted.
func refusedMemberName(w http.ResponseWriter, target davTarget) bool {
	if !target.Resource || store.ValidMemberName(target.ResourceName) {
		return false
	}
	if target.Domain == davPathAddressBook {
		writeCardDAVPrecondition(w, http.StatusBadRequest, conditionValidAddressData)
	} else {
		writeCalDAVError(w, http.StatusForbidden, conditionValidCalendarObjectResource)
	}
	return true
}

// destinationNameRefused reports whether a COPY or MOVE of the object stored
// as sourceName is refused the destination name destName, as a PUT of that
// name is. A name the object is already stored under is kept whatever its
// length, since its index entry fits, but not one store.ValidMemberName
// refuses.
func destinationNameRefused(destName, sourceName string) bool {
	if !store.ValidMemberName(destName) {
		return true
	}
	return len(destName) > store.MaxIdentifierOctets && destName != sourceName
}
