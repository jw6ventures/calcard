package dav

import (
	"net/http"
	"path"
	"slices"
	"strings"
)

// Extension registers DAV behavior into a server registry.
type Extension interface {
	RegisterDAV(*Registry)
}

// MethodHandler serves a request for a method registered with RegisterMethod. Unless the route is MethodAuthNone, the request context carries an authenticated user.
type MethodHandler func(http.ResponseWriter, *http.Request)

// ReportHandler answers a REPORT registered for a path and report name. It reports whether it wrote the response; false leaves the request to the built-in report handling.
type ReportHandler func(http.ResponseWriter, *http.Request, RequestContext) bool

// PutValidator inspects a PUT before the resource is stored. A non-nil error refuses the request: a *ResponseError sets the status and body, an unavailable store is answered 503, and any other error 400.
type PutValidator func(PutValidation) error

// CollectionContributor adds collections to the PROPFIND listing of exactly the path it is registered for.
type CollectionContributor func(RequestContext) ([]Collection, error)

// PropfindDecorator adjusts the properties of each PROPFIND response at or under the path it is registered for. A non-nil error fails the request.
type PropfindDecorator func(RequestContext, *PropfindProperties) error

// MethodAuthPolicy says whether a registered method route serves unauthenticated requests.
type MethodAuthPolicy int

const (
	// MethodAuthRequired serves the route only to authenticated requests; it is the zero value.
	MethodAuthRequired MethodAuthPolicy = iota
	// MethodAuthNone serves the route to unauthenticated requests too.
	MethodAuthNone
)

// MethodOptions configures a method route.
type MethodOptions struct {
	Auth MethodAuthPolicy
}

// Collection is a lightweight collection response that extensions can append
// to PROPFIND discovery results.
type Collection struct {
	Href string
	Name string
}

type routeRegistration struct {
	method  string
	prefix  string
	options MethodOptions
	handler MethodHandler
}

type reportRegistration struct {
	prefix       string
	name         string
	handler      ReportHandler
	overrideCore bool
}

type putValidatorRegistration struct {
	prefix    string
	validator PutValidator
}

type collectionContributorRegistration struct {
	prefix      string
	contributor CollectionContributor
}

type propfindDecoratorRegistration struct {
	prefix    string
	decorator PropfindDecorator
}

// Registry stores default DAV modules and caller-provided extensions.
type Registry struct {
	collections            []string
	extensions             []string // collections outside the default DAV trees
	methodHandlers         []routeRegistration
	reportHandlers         []reportRegistration
	putValidators          []putValidatorRegistration
	collectionContributors []collectionContributorRegistration
	propfindDecorators     []propfindDecoratorRegistration
}

// NewRegistry returns an empty Registry. NewDavServer registers the default modules in its own.
func NewRegistry() *Registry {
	return &Registry{}
}

// RegisterCollection declares prefix a DAV collection. One outside the default /dav trees is listed under its parent in PROPFIND and answers OPTIONS without the CalDAV and CardDAV classes. Registering a prefix twice is a no-op.
func (r *Registry) RegisterCollection(prefix string) {
	prefix = normalizeRegistryPrefix(prefix)
	if slices.Contains(r.collections, prefix) {
		return
	}
	r.collections = append(r.collections, prefix)
	if !isDefaultDAVPath(prefix) {
		r.extensions = append(r.extensions, prefix)
	}
}

// RegisterMethod serves method (case-insensitive) for paths at or under prefix. A nil handler or empty method is ignored. The longest matching prefix wins, a later registration winning a tie; on the default DAV trees a built-in method is never routed here.
func (r *Registry) RegisterMethod(method, prefix string, opts MethodOptions, handler MethodHandler) {
	if handler == nil {
		return
	}
	method = strings.ToUpper(strings.TrimSpace(method))
	if method == "" {
		return
	}
	r.methodHandlers = append(r.methodHandlers, routeRegistration{
		method:  method,
		prefix:  normalizeRegistryPrefix(prefix),
		options: opts,
		handler: handler,
	})
}

// RegisterReport answers the REPORT named reportName (its local name, such as "calendar-query") under prefix. On the default DAV trees a built-in report is not routed here; see RegisterReportOverride.
func (r *Registry) RegisterReport(prefix, reportName string, handler ReportHandler) {
	r.registerReport(prefix, reportName, handler, false)
}

// RegisterReportOverride is RegisterReport for a report the default modules also serve: the handler runs first, and a false return falls back to the built-in report.
func (r *Registry) RegisterReportOverride(prefix, reportName string, handler ReportHandler) {
	r.registerReport(prefix, reportName, handler, true)
}

func (r *Registry) registerReport(prefix, reportName string, handler ReportHandler, overrideCore bool) {
	if handler == nil {
		return
	}
	r.reportHandlers = append(r.reportHandlers, reportRegistration{
		prefix:       normalizeRegistryPrefix(prefix),
		name:         strings.TrimSpace(reportName),
		handler:      handler,
		overrideCore: overrideCore,
	})
}

// RegisterPutValidator runs validator on every PUT at or under prefix before the resource is stored. Matching validators run in registration order and the first error refuses the PUT.
func (r *Registry) RegisterPutValidator(prefix string, validator PutValidator) {
	if validator == nil {
		return
	}
	r.putValidators = append(r.putValidators, putValidatorRegistration{
		prefix:    normalizeRegistryPrefix(prefix),
		validator: validator,
	})
}

// RegisterCollectionContributor adds contributor's collections to the PROPFIND listing of exactly prefix.
func (r *Registry) RegisterCollectionContributor(prefix string, contributor CollectionContributor) {
	if contributor == nil {
		return
	}
	r.collectionContributors = append(r.collectionContributors, collectionContributorRegistration{
		prefix:      normalizeRegistryPrefix(prefix),
		contributor: contributor,
	})
}

// RegisterPropfindDecorator runs decorator over each PROPFIND response at or under prefix.
func (r *Registry) RegisterPropfindDecorator(prefix string, decorator PropfindDecorator) {
	if decorator == nil {
		return
	}
	r.propfindDecorators = append(r.propfindDecorators, propfindDecoratorRegistration{
		prefix:    normalizeRegistryPrefix(prefix),
		decorator: decorator,
	})
}

// HasCollection reports whether prefix has been registered as a collection.
func (r *Registry) HasCollection(prefix string) bool {
	return slices.Contains(r.collections, normalizeRegistryPrefix(prefix))
}

// longestPrefix is the eligible item with the longest prefix, a later item
// winning a tie.
func longestPrefix[T any](items []T, prefix func(T) string, eligible func(T) bool) (T, bool) {
	var selected T
	found := false
	for _, c := range items {
		if eligible(c) && (!found || len(prefix(c)) >= len(prefix(selected))) {
			selected, found = c, true
		}
	}
	return selected, found
}

func (r *Registry) methodRoute(method, requestPath string) (routeRegistration, bool) {
	// Registered methods are normalized once at registration; HTTP methods
	// arrive canonically uppercase, so no per-request normalization is needed.
	cleanPath := normalizeRegistryPrefix(requestPath)
	defaultPath := isDefaultDAVPath(cleanPath)
	return longestPrefix(r.methodHandlers, func(c routeRegistration) string { return c.prefix }, func(c routeRegistration) bool {
		return c.method == method && registryPrefixMatch(cleanPath, c.prefix) && !(defaultPath && isCoreDAVMethod(c.method))
	})
}

// RegisteredMethods lists the distinct methods registered with RegisterMethod, in registration order.
func (r *Registry) RegisteredMethods() []string {
	var methods []string
	for _, candidate := range r.methodHandlers {
		if !slices.Contains(methods, candidate.method) {
			methods = append(methods, candidate.method)
		}
	}
	return methods
}

func (r *Registry) reportHandler(requestPath, reportName string) (ReportHandler, bool) {
	cleanPath := normalizeRegistryPrefix(requestPath)
	reportName = strings.TrimSpace(reportName)
	requiresOverride := isDefaultDAVPath(cleanPath) && isCoreReportName(reportName)
	selected, found := longestPrefix(r.reportHandlers, func(c reportRegistration) string { return c.prefix }, func(c reportRegistration) bool {
		return (!requiresOverride || c.overrideCore) && c.name == reportName && registryPrefixMatch(cleanPath, c.prefix)
	})
	return selected.handler, found
}

func (r *Registry) registeredMethodsForPath(requestPath string) []string {
	cleanPath := normalizeRegistryPrefix(requestPath)
	defaultPath := isDefaultDAVPath(cleanPath)
	var methods []string
	for _, candidate := range r.methodHandlers {
		if !registryPrefixMatch(cleanPath, candidate.prefix) || (defaultPath && isCoreDAVMethod(candidate.method)) {
			continue
		}
		if !slices.Contains(methods, candidate.method) {
			methods = append(methods, candidate.method)
		}
	}
	return methods
}

func (r *Registry) validatePut(v PutValidation) error {
	cleanPath := normalizeRegistryPrefix(v.Path)
	for _, candidate := range r.putValidators {
		if registryPrefixMatch(cleanPath, candidate.prefix) {
			if err := candidate.validator(v); err != nil {
				return err
			}
		}
	}
	return nil
}

// hasPutValidator reports whether a validator would see a PUT to requestPath.
func (r *Registry) hasPutValidator(requestPath string) bool {
	cleanPath := normalizeRegistryPrefix(requestPath)
	for _, candidate := range r.putValidators {
		if registryPrefixMatch(cleanPath, candidate.prefix) {
			return true
		}
	}
	return false
}

func (r *Registry) contributeCollections(ctx RequestContext) ([]Collection, error) {
	cleanPath := normalizeRegistryPrefix(ctx.Path)
	collections := r.staticChildCollections(cleanPath)
	for _, candidate := range r.collectionContributors {
		if cleanPath != candidate.prefix {
			continue
		}
		added, err := candidate.contributor(ctx)
		if err != nil {
			return nil, err
		}
		collections = append(collections, added...)
	}
	return collections, nil
}

func (r *Registry) staticChildCollections(parent string) []Collection {
	parent = normalizeRegistryPrefix(parent)
	var collections []Collection
	for _, collection := range r.extensions {
		if normalizeRegistryPrefix(path.Dir(collection)) != parent {
			continue
		}
		href := collection
		if !strings.HasSuffix(href, "/") {
			href += "/"
		}
		collections = append(collections, Collection{
			Href: href,
			Name: path.Base(collection),
		})
	}
	return collections
}

func (r *Registry) registeredExtensionCollection(requestPath string) (Collection, bool) {
	cleanPath := normalizeRegistryPrefix(requestPath)
	for _, collection := range r.extensions {
		if cleanPath != collection {
			continue
		}
		return Collection{
			Href: cleanPath + "/",
			Name: path.Base(cleanPath),
		}, true
	}
	return Collection{}, false
}

func (r *Registry) isExtensionPath(requestPath string) bool {
	cleanPath := normalizeRegistryPrefix(requestPath)
	if isDefaultDAVPath(cleanPath) {
		return false
	}
	for _, collection := range r.extensions {
		if registryPrefixMatch(cleanPath, collection) {
			return true
		}
	}
	return false
}

func (r *Registry) decoratePropfind(ctx RequestContext, props *PropfindProperties) error {
	cleanPath := normalizeRegistryPrefix(ctx.Path)
	for _, candidate := range r.propfindDecorators {
		if !registryPrefixMatch(cleanPath, candidate.prefix) {
			continue
		}
		if err := candidate.decorator(ctx, props); err != nil {
			return err
		}
	}
	return nil
}

func normalizeRegistryPrefix(prefix string) string {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		return "/"
	}
	clean := path.Clean(prefix)
	if !strings.HasPrefix(clean, "/") {
		clean = "/" + clean
	}
	return clean
}

func registryPrefixMatch(requestPath, prefix string) bool {
	if requestPath == prefix {
		return true
	}
	if prefix == "/" {
		return true
	}
	return strings.HasPrefix(requestPath, strings.TrimSuffix(prefix, "/")+"/")
}

// defaultDAVCollections are the service root and the three collection roots
// the default modules serve.
var defaultDAVCollections = []string{davRootPath, principalPrefix, calendarPrefix, addressBookPrefix}

func isDefaultDAVPath(requestPath string) bool {
	requestPath = normalizeRegistryPrefix(requestPath)
	return requestPath == davRootPath || slices.ContainsFunc(defaultDAVCollections[1:], func(root string) bool {
		return registryPrefixMatch(requestPath, root)
	})
}

func registerDefaultDAVModules(r *Registry) {
	for _, prefix := range defaultDAVCollections {
		r.RegisterCollection(prefix)
	}
}

func isCoreReportName(reportName string) bool {
	switch reportName {
	case reportNameCalendarQuery, reportNameCalendarMultiget, reportNameFreeBusyQuery,
		reportNameAddressbookQuery, reportNameAddressbookMultiget,
		reportNameSyncCollection, reportNameExpandProperty:
		return true
	default:
		return false
	}
}

func isCoreDAVMethod(method string) bool {
	switch method {
	case http.MethodHead, http.MethodGet, http.MethodOptions, http.MethodPut, http.MethodDelete,
		methodPropfind, methodProppatch, methodMkcol, methodMkcalendar, methodReport, methodCopy, methodMove, methodLock, methodUnlock, methodACL:
		return true
	default:
		return false
	}
}
