package dav

const (
	httpStatusOK                  = "HTTP/1.1 200 OK"
	httpStatusConflict            = "HTTP/1.1 409 Conflict"
	httpStatusNotAcceptable       = "HTTP/1.1 406 Not Acceptable"
	httpStatusForbidden           = "HTTP/1.1 403 Forbidden"
	httpStatusNotFound            = "HTTP/1.1 404 Not Found"
	httpStatusInternalServerError = "HTTP/1.1 500 Internal Server Error"
	httpStatusFailedDependency    = "HTTP/1.1 424 Failed Dependency"
	httpStatusInsufficientStorage = "HTTP/1.1 507 Insufficient Storage"
)
