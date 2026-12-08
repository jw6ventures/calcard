package dav

import "net/http"

func writeCardDAVPrecondition(w http.ResponseWriter, status int, condition string) {
	writeConditionError(w, status, namespaceCardDAV, condition)
}
