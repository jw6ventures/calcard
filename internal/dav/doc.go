// Package dav implements the WebDAV, CalDAV (RFC 4791) and CardDAV (RFC 6352)
// server for calcard, including scheduling free/busy (RFC 6638) and WebDAV ACL.
//
// # Entry point
//
// [DavServer] is the package's HTTP entry point. Construct it with
// [NewDavServer] and mount it as an http.Handler; its ServeHTTP dispatches each
// WebDAV/CalDAV/CardDAV method to the matching handler. Core methods are
// implemented as methods on *DavServer.
//
// # Extensibility
//
// Beyond the built-in modules, behaviour is pluggable through a [Registry]:
// callers pass [Extension] values in [Options], and each extension registers
// additional methods, REPORTs, PUT validators, collection contributors and
// PROPFIND decorators (see registry.go). ServeHTTP offers every request to
// handleRegisteredMethod before its built-in method dispatch.
//
// # File layout
//
// Request handling is split by HTTP method and concern. Files are grouped by
// prefix; a group's shared primitives sit in the unprefixed files named below.
//
// Entry, routing, errors:
//
//	server.go                      DavServer, ServeHTTP dispatch, unservable-target refusal, default modules
//	registry.go                    Extension/Registry plugin model
//	extension_api.go               exported extension types: RequestContext, PropfindProperties, XMLProperty, PutValidation, ResponseError
//	errors.go                      package error sentinels
//	http_errors.go                 server-failure / store-unavailable / ResponseError writers
//	http_status.go                 multistatus status-line constants
//	condition_errors.go            DAV:error precondition body writers (generic)
//	caldav_errors.go               CalDAV precondition writers
//	carddav_errors.go              CardDAV precondition writers
//	options.go                     OPTIONS, HEAD, Allow computation
//
// Request admission and per-request state:
//
//	body_admission.go              request-body admission, bounded body reads, bodiless-method refusal
//	read_snapshot_lifetime.go      read-snapshot admission
//	request_state.go               per-request caches (davRequestState)
//	work_budget.go                 REPORT and transfer recurrence-work budgets
//
// Paths and hrefs:
//
//	dav_paths.go                   collection/object path builders, DAV path normalizers
//	dav_target.go                  davTarget parsing, member naming, calendar slug rules
//	canonical_paths.go             canonical (stored) path resolution
//	member_resolution.go           member-name resolution and its request cache
//	member_names.go                storable member names and refused destination names
//	collection_resolution.go       collection ID and object path resolution
//	href_resolution.go             local-origin and DAV:href reference resolution
//	href_builders.go               response/Location href builders
//
// Methods:
//
//	get.go                         GET
//	put.go                         PUT
//	media_types.go                 PUT media-type and charset checks
//	delete.go                      DELETE
//	copymove.go                    COPY, MOVE
//	calendar_collection_transfer.go calendar collection COPY, MOVE
//	mkcol.go                       MKCOL, MKCALENDAR
//	mkcol_extended.go              extended MKCOL body and its mkcol-response
//	proppatch.go                   PROPPATCH
//	propfind.go                    PROPFIND
//	acl.go                         ACL method, decision layers, ACL validation
//
// PROPFIND:
//
//	propfind_build.go              propfindBuild engine, budget, member paging
//	propfind_calendar.go           calendar hierarchy responses and birthday members
//	propfind_addressbook.go        address-book hierarchy responses
//	propfind_principals.go         principal and root responses
//	propfind_lock_null.go          lock-null resource responses
//	propfind_decoration.go         live/dead/ACL/lock property decoration
//	propfind_dead_props.go         dead-property paging and byte budgeting
//	propfind_privileges.go         owner, current-user-privilege-set computation
//	propfind_property_table.go     property table: kinds, spec rows, qnames
//	propfind_filter.go             per-kind response filtering, propname
//	propfind_allprop.go            allprop exclusions (calendar, address book, principal)
//	prop_selector_limits.go        requested-property limit
//	propstat_responses.go          collection/object propstat response constructors
//	supported_reports.go           supported-report-set values
//	supported_data.go              supported component/data properties
//	collations.go                  collation advertising and folding
//	calendar_timezone_property.go  CALDAV:calendar-timezone value wrapping
//
// REPORT:
//
//	report.go                      REPORT dispatch
//	report_grammar.go              REPORT grammar faults, constructors, token-walk helpers
//	report_body_limits.go          REPORT body size, depth and filter limits
//	report_bodies.go               member body streaming shared by REPORTs
//	report_multiget.go             multiget member reading
//	report_response_builder.go     report response finisher/builder, report data responses
//	report_calendar.go             calendar-query/multiget REPORTs and DB filter pushdown
//	report_calendar_sync.go        calendar sync-collection REPORT
//	calendar_filter_match.go       CalDAV §9.7 filter evaluator and text-match
//	report_calendar_validation.go  request-side filter semantics and time-range date limits
//	report_calendar_grammar.go     calendar REPORT body grammar
//	report_calendar_data_grammar.go calendar-data content model
//	report_freebusy.go             free-busy-query REPORT and VFREEBUSY output
//	report_freebusy_grammar.go     free-busy-query body grammar
//	freebusy_periods.go            free-busy period derivation and budgets
//	report_addressbook.go          address-book REPORTs
//	report_expand_property.go      expand-property REPORT
//	report_acl.go                  RFC 3744 ACL REPORTs
//	sync_collection.go             sync-collection paging
//	sync_token.go                  sync token encoding
//	limits.go                      configured DAV limits and their defaults
//	multistatus_limits.go          multistatus truncation and build limits
//	multistatus_budget.go          multistatus byte budget and bounded buffer
//	multistatus_write.go           multistatus construction and writing
//
// ACL and locks:
//
//	acl_props.go                   DAV:acl / supported-privilege-set property builders
//	acl_errors.go                  privilege-refusal contract and error writers
//	acl_decider.go                 batched member decisions, member policies and ACL prefetch
//	privilege_context.go           per-resource privilege decisions for both domains
//	privilege_names.go             privilege names DAV:current-user-privilege-set reports
//	acl_cache.go                   per-request ACL entry cache
//	calendar_access.go             calendar loading, privilege decisions
//	addressbook_access.go          address-book loading, privilege decisions
//	object_access.go               object-read authorization across domains
//	lock.go                        LOCK, UNLOCK
//	lock_privileges.go             lock-creation privilege and target-state checks
//	lock_enforcement.go            write-time lock checks, preconditions, collection lock rebinding
//	lock_discovery.go              lockdiscovery/supportedlock properties, lock lookup
//	lock_cache.go                  per-request lock index
//	if_header.go                   If header grammar and state
//	preconditions.go               conditional-request evaluation
//
// XML:
//
//	xml_multistatus.go             multistatus/response/propstat/prop models, namespaces
//	xml_fragment_writer.go         namespace-preserving fragment re-serializer
//	xml_namespace_scope.go         namespace bindings in scope, attribute and declaration checks
//	xml_request_models.go          REPORT/PROPFIND request and filter models
//	xml_write_bodies.go            PROPPATCH, MKCALENDAR bodies
//	xml_properties.go              href, supported-* and collation property models
//	xml_acl.go                     ACL and privilege models and decoders
//	xml_lock.go                    lock models
//	xml_helpers.go                 safe unmarshal, element/text decode, XML name helpers
//	xml_chardata.go                XML character-data validation
//
// Calendar data:
//
//	calendar_data.go               calendar-data projection
//	calendar_data_transforms.go    calendar-data expand and limit transforms
//	calendar_analysis.go           calendar object analysis for store columns
//	calendar_event_metadata.go     EventWriteMetadata derivation
//	calendar_object_rules.go       component content-model tables and name sets
//	calendar_object_fault.go       calendarObjectFault and its response writer
//	calendar_object_structure.go   structural validation of calendar objects
//	calendar_object_dates.go       date and period value validation
//	calendar_object_properties.go  submitted-property validation
//	calendar_object_validation.go  validation entry points (storage, read, API)
//	calendar_object_edits.go       server-side body completion edits and legacy line canonicalization
//	calendar_object_tzid_rewrite.go TZID rewrite edits
//	calendar_host_timezones.go     host-generated VTIMEZONE spans and edits
//	submitted_zones.go             submitted VTIMEZONE reading
//	calendar_timezone.go           VTIMEZONE and calendar-timezone validators
//	ical_tree.go                   icalNode model and parsing
//	ical_property.go               content-line/property reader
//	ical_writer.go                 icalNode serialization
//	ical_fold.go                   content-line folding
//	event_instances.go             EventInstances expander
//	time_range.go                  time-range matcher core and TZID/date resolution
//	time_range_bounds.go           time-range request bounds and component/property sets
//	time_range_components.go       per-component §9.9 overlap tables
//	time_range_recurrence.go       recurrence-set expansion for time-range tests
//	time_range_alarm.go            VALARM time-range tests
//	time_range_property.go         property-level time-range tests
//	floating_zone.go               floating-time zone resolution
//
// Contact data and the birthday calendar:
//
//	carddav_filter.go              CardDAV §10.5 filter validation and evaluation
//	carddav_address_data.go        CARDDAV:address-data selection and report responses
//	carddav_accept.go              vCard version negotiation for GET and address-data
//	validate_vcard.go              vCard validation
//	vcard_line.go                  vCard content-line model
//	vcard_version.go               vCard 3.0/4.0 conversion
//	vcard_version_names.go         N/FN derivation during conversion
//	vcard_version_binary.go        binary and URI value conversion
//	vcard_version_values.go        date, time, zone and geo value conversion
//	birthday.go                    birthday calendar identity, state, mutation guard and privileges
//	birthday_event.go              birthday event generation
//	birthday_report.go             birthday calendar REPORTs
package dav
