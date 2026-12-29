package store

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"hash/fnv"
	"path"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	icalpkg "github.com/jw6ventures/calcard/internal/ical"
	"github.com/jw6ventures/calcard/internal/util"
	"github.com/jw6ventures/calcard/internal/vcard"
	"github.com/lib/pq"
)

// userRepo implements UserRepository.
type userRepo struct {
	pool dbPool
}

func (r *userRepo) UpsertOAuthUser(ctx context.Context, subject, email, fullName, firstName string) (*User, error) {
	const q = `
WITH previous AS MATERIALIZED (
    SELECT id, primary_email FROM users WHERE oauth_subject = $1
), upserted AS (
INSERT INTO users (oauth_subject, primary_email, full_name, first_name)
VALUES ($1, $2, $3, $4)
ON CONFLICT (oauth_subject) DO UPDATE SET
        primary_email = EXCLUDED.primary_email,
        full_name = EXCLUDED.full_name,
        first_name = EXCLUDED.first_name,
        last_login_at = NOW()
RETURNING id, oauth_subject, primary_email, full_name, first_name, created_at, last_login_at, onboarding_completed_at, week_start
), revoked AS (
    UPDATE app_passwords
    SET revoked_at = NOW()
    WHERE user_id = (SELECT id FROM upserted)
      AND revoked_at IS NULL
      AND EXISTS (
          SELECT 1 FROM previous
          WHERE previous.primary_email IS DISTINCT FROM $2
      )
    RETURNING id
)
SELECT id, oauth_subject, primary_email, full_name, first_name, created_at, last_login_at, onboarding_completed_at, week_start
FROM upserted
`
	if err := inReadSnapshot(ctx); err != nil {
		return nil, err
	}
	defer observeDB(ctx, "users.upsert_oauth")()
	row := r.pool.QueryRowContext(ctx, q, subject, email, fullName, firstName)
	var u User
	if err := row.Scan(&u.ID, &u.OAuthSubject, &u.PrimaryEmail, &u.FullName, &u.FirstName, &u.CreatedAt, &u.LastLoginAt, &u.OnboardingCompletedAt, &u.WeekStart); err != nil {
		return nil, err
	}
	return &u, nil
}

func (r *userRepo) GetByID(ctx context.Context, id int64) (*User, error) {
	const q = `SELECT id, oauth_subject, primary_email, full_name, first_name, created_at, last_login_at, onboarding_completed_at, week_start FROM users WHERE id=$1`
	defer observeDB(ctx, "users.get_by_id")()
	var u User
	if err := r.pool.QueryRowContext(ctx, q, id).Scan(&u.ID, &u.OAuthSubject, &u.PrimaryEmail, &u.FullName, &u.FirstName, &u.CreatedAt, &u.LastLoginAt, &u.OnboardingCompletedAt, &u.WeekStart); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &u, nil
}

func (r *userRepo) GetByEmail(ctx context.Context, email string) (*User, error) {
	const q = `SELECT id, oauth_subject, primary_email, full_name, first_name, created_at, last_login_at, onboarding_completed_at, week_start FROM users WHERE primary_email=$1`
	defer observeDB(ctx, "users.get_by_email")()
	var u User
	if err := r.pool.QueryRowContext(ctx, q, email).Scan(&u.ID, &u.OAuthSubject, &u.PrimaryEmail, &u.FullName, &u.FirstName, &u.CreatedAt, &u.LastLoginAt, &u.OnboardingCompletedAt, &u.WeekStart); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &u, nil
}

func (r *userRepo) ListActive(ctx context.Context) ([]User, error) {
	const q = `SELECT id, oauth_subject, primary_email, full_name, first_name, created_at, last_login_at, onboarding_completed_at, week_start FROM users WHERE last_login_at IS NOT NULL ORDER BY COALESCE(NULLIF(full_name, ''), primary_email), primary_email`
	defer observeDB(ctx, "users.list_active")()
	rows, err := r.pool.QueryContext(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var users []User
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.OAuthSubject, &u.PrimaryEmail, &u.FullName, &u.FirstName, &u.CreatedAt, &u.LastLoginAt, &u.OnboardingCompletedAt, &u.WeekStart); err != nil {
			return nil, err
		}
		users = append(users, u)
	}
	return users, rows.Err()
}

// MarkOnboardingComplete records that the user has finished the welcome tour.
// It is idempotent: a user who has already completed onboarding is left unchanged.
func (r *userRepo) MarkOnboardingComplete(ctx context.Context, userID int64) error {
	const q = `UPDATE users SET onboarding_completed_at = NOW() WHERE id=$1 AND onboarding_completed_at IS NULL`
	defer observeDB(ctx, "users.mark_onboarding")()
	_, err := r.pool.ExecContext(ctx, q, userID)
	return err
}

// SetWeekStart records the weekday the user's calendar grids open on.
func (r *userRepo) SetWeekStart(ctx context.Context, userID int64, weekStart time.Weekday) error {
	if weekStart < time.Sunday || weekStart > time.Saturday {
		return errors.New("week start is not a weekday")
	}
	const q = `UPDATE users SET week_start = $2 WHERE id=$1`
	defer observeDB(ctx, "users.set_week_start")()
	_, err := r.pool.ExecContext(ctx, q, userID, int(weekStart))
	return err
}

// calendarRepo implements CalendarRepository.
type calendarRepo struct {
	pool dbPool
}

func sqlLiteralList(items ...string) string {
	quoted := make([]string, 0, len(items))
	for _, item := range items {
		quoted = append(quoted, "'"+item+"'")
	}
	return strings.Join(quoted, ", ")
}

func calendarACLBooleanExpr(userParam string, privileges ...string) string {
	return aclOrderedBooleanExpr("a.resource_path = '/dav/calendars/' || c.id::text", userParam, privileges...)
}

// aclPrincipalListExpr lists the stored principal_href values an entry naming
// the user can hold, the hrefs acl.PrincipalHrefs lists for the in-memory
// deciders.
func aclPrincipalListExpr(userParam string) string {
	return "('DAV:all', 'DAV:authenticated', '/dav/principals/' || " + userParam + "::text || '/', '/dav/principals/' || " + userParam + "::text)"
}

// A member's ACL entries are the ones stored at exactly its state path,
// events.object_acl_path or contacts.object_acl_path (MemberStatePath), so the
// member predicates are an index-backed equality on acl_entries.resource_path.
func aclOrderedDecisionExpr(resourcePredicate, userParam string, privileges ...string) string {
	privilegeList := sqlLiteralList(privileges...)
	return `(SELECT a.is_grant
           FROM acl_entries a
           WHERE ` + resourcePredicate + `
             AND a.principal_href IN ` + aclPrincipalListExpr(userParam) + `
             AND a.privilege IN (` + privilegeList + `)
           ORDER BY a.ace_order, a.id
           LIMIT 1)`
}

func aclOrderedBooleanExpr(resourcePredicate, userParam string, privileges ...string) string {
	return `COALESCE(` + aclOrderedDecisionExpr(resourcePredicate, userParam, privileges...) + `, FALSE)`
}

func calendarEventACLAllowsExpr(userParam string, privileges ...string) string {
	return aclOrderedBooleanExpr("a.resource_path = e.object_acl_path", userParam, privileges...)
}

func calendarEventACLAllowsWithCollectionFallbackExpr(userParam string, privileges ...string) string {
	return `COALESCE(` + aclOrderedDecisionExpr("a.resource_path = e.object_acl_path", userParam, privileges...) + `, ` + calendarACLBooleanExpr(userParam, privileges...) + `)`
}

func addressBookACLBooleanExpr(userParam string, privileges ...string) string {
	return aclOrderedBooleanExpr("a.resource_path = '/dav/addressbooks/' || b.id::text", userParam, privileges...)
}

func contactACLBooleanExpr(userParam string, privileges ...string) string {
	return aclOrderedBooleanExpr("a.resource_path = c.object_acl_path", userParam, privileges...)
}

func calendarACLAnyAccessExpr(userParam string) string {
	return `(` +
		calendarACLBooleanExpr(userParam, "read", "all") + `
           OR ` + calendarACLBooleanExpr(userParam, "read-free-busy", "read", "all") + `
           OR ` + calendarACLBooleanExpr(userParam, "write", "all") + `
           OR ` + calendarACLBooleanExpr(userParam, "write-content", "write", "all") + `
           OR ` + calendarACLBooleanExpr(userParam, "write-properties", "write", "all") + `
		   OR ` + calendarACLBooleanExpr(userParam, "bind", "write", "all") + `
		   OR ` + calendarACLBooleanExpr(userParam, "unbind", "write", "all") + `
       )`
}

// calendarObjectACLAnyAccessExpr is true when the principal has any access to at
// least one object inside calendar c via an object-level ACL. It drives from the
// principal's grant entries (typically a handful) joined to the matching event,
// rather than scanning every event in the calendar, then re-applies the full
// per-privilege grant/deny check so deny semantics are preserved exactly.
func calendarObjectACLAnyAccessExpr(userParam string) string {
	return `EXISTS (
           SELECT 1
           FROM acl_entries g0
           JOIN events e
             ON e.calendar_id = c.id
            AND e.object_acl_path = g0.resource_path
           WHERE g0.principal_href IN ` + aclPrincipalListExpr(userParam) + `
             AND g0.is_grant = TRUE
             AND (
                 ` + calendarEventACLAllowsExpr(userParam, "read", "all") + `
                 OR ` + calendarEventACLAllowsExpr(userParam, "read-free-busy", "read", "all") + `
                 OR ` + calendarEventACLAllowsExpr(userParam, "write", "all") + `
                 OR ` + calendarEventACLAllowsExpr(userParam, "write-content", "write", "all") + `
                 OR ` + calendarEventACLAllowsExpr(userParam, "write-properties", "write", "all") + `
                 OR ` + calendarEventACLAllowsExpr(userParam, "bind", "write", "all") + `
                 OR ` + calendarEventACLAllowsExpr(userParam, "unbind", "write", "all") + `
             )
       )`
}

// aclGrantedCollectionIDsExpr selects, for each grant entry naming the user,
// the id of the collection whose own ACL path, collectionPrefix || id::text,
// the entry is stored at, and NULL for an entry stored anywhere else. The cast
// is guarded so that no stored path can fail the statement: every bigint's text
// form passes the guards. A tail with leading zeros yields an id whose path it
// is not; callers only narrow candidates with these ids and leave the decision
// to the ACL predicates, which compare the full path.
func aclGrantedCollectionIDsExpr(collectionPrefix, userParam string) string {
	tail := "substr(g.resource_path, " + strconv.Itoa(len(collectionPrefix)+1) + ")"
	return `SELECT CASE
                      WHEN g.resource_path !~ '^` + collectionPrefix + `-?[0-9]{1,19}$' THEN NULL
                      WHEN ` + tail + `::numeric BETWEEN -9223372036854775808 AND 9223372036854775807 THEN ` + tail + `::bigint
                  END
           FROM acl_entries g
           WHERE g.principal_href IN ` + aclPrincipalListExpr(userParam) + `
             AND g.is_grant = TRUE`
}

// calendarObjectGrantedEventsExpr selects column of the events (aliased ge)
// that a grant entry naming the user is stored at, by their object_acl_path.
func calendarObjectGrantedEventsExpr(column, userParam string) string {
	return `SELECT ` + column + `
           FROM acl_entries g
           JOIN events ge ON ge.object_acl_path = g.resource_path
           WHERE g.principal_href IN ` + aclPrincipalListExpr(userParam) + `
             AND g.is_grant = TRUE`
}

// sharedCalendarCandidateIDsExpr selects the ids of every calendar on which
// calendarACLAnyAccessExpr, calendarObjectACLAnyAccessExpr or
// calendarEventACLAllowsWithCollectionFallbackExpr can hold for the user, and
// possibly of others. Each predicate reads only entries naming one of the
// user's principal hrefs and holds only through a grant among them, stored at
// the calendar's own path or at the object_acl_path of one of its events. A
// listing that narrows to these ids before the predicates decide reads the
// calendars the user's entries name instead of every tenant's.
func sharedCalendarCandidateIDsExpr(userParam string) string {
	return aclGrantedCollectionIDsExpr("/dav/calendars/", userParam) + `
           UNION ALL
           ` + calendarObjectGrantedEventsExpr("ge.calendar_id", userParam)
}

func (r *calendarRepo) ListByUser(ctx context.Context, userID int64) ([]Calendar, error) {
	const q = `SELECT id, user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components, ctag, created_at, updated_at FROM calendars WHERE user_id=$1 ORDER BY created_at`
	defer observeDB(ctx, "calendars.list_by_user")()
	rows, err := r.pool.QueryContext(ctx, q, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Calendar
	for rows.Next() {
		var c Calendar
		var nameLang, slug, description, descriptionLang, timezone, color sql.NullString
		var components pq.StringArray
		if err := rows.Scan(&c.ID, &c.UserID, &c.Name, &nameLang, &slug, &description, &descriptionLang, &timezone, &color, &components, &c.CTag, &c.CreatedAt, &c.UpdatedAt); err != nil {
			return nil, err
		}
		c.NameLang = nullableString(nameLang)
		c.Slug = nullableString(slug)
		c.Description = nullableString(description)
		c.DescriptionLang = nullableString(descriptionLang)
		c.Timezone = nullableString(timezone)
		c.Color = nullableString(color)
		c.SupportedComponents = components
		result = append(result, c)
	}
	return result, rows.Err()
}

func (r *calendarRepo) GetByID(ctx context.Context, id int64) (*Calendar, error) {
	const q = `SELECT id, user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components, ctag, created_at, updated_at FROM calendars WHERE id=$1`
	defer observeDB(ctx, "calendars.get_by_id")()
	var c Calendar
	var nameLang, slug, description, descriptionLang, timezone, color sql.NullString
	var components pq.StringArray
	if err := r.pool.QueryRowContext(ctx, q, id).Scan(&c.ID, &c.UserID, &c.Name, &nameLang, &slug, &description, &descriptionLang, &timezone, &color, &components, &c.CTag, &c.CreatedAt, &c.UpdatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	c.NameLang = nullableString(nameLang)
	c.Slug = nullableString(slug)
	c.Description = nullableString(description)
	c.DescriptionLang = nullableString(descriptionLang)
	c.Timezone = nullableString(timezone)
	c.Color = nullableString(color)
	c.SupportedComponents = components
	return &c, nil
}

var listAccessibleCalendarsQuery = `
SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,
       u.primary_email as owner_email,
       CASE WHEN c.user_id = $1 THEN FALSE ELSE TRUE END as shared,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "read", "all") + ` END as can_read,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "read-free-busy", "read", "all") + ` END as can_read_free_busy,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "write", "all") + ` END as can_write,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "write-content", "write", "all") + ` END as can_write_content,
       CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "write-properties", "write", "all") + ` END as can_write_properties,
		CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "bind", "write", "all") + ` END as can_bind,
		CASE WHEN c.user_id = $1 THEN TRUE ELSE ` + calendarACLBooleanExpr("$1", "unbind", "write", "all") + ` END as can_unbind
FROM calendars c
JOIN users u ON u.id = c.user_id
WHERE c.id IN (
          SELECT owned.id FROM calendars owned WHERE owned.user_id = $1
          UNION ALL
          ` + sharedCalendarCandidateIDsExpr("$1") + `
      )
  AND (
      c.user_id = $1
      OR (
          c.user_id <> $1
          AND (` + calendarACLAnyAccessExpr("$1") + `
               OR ` + calendarObjectACLAnyAccessExpr("$1") + `)
      )
  )
ORDER BY shared, name
`

func (r *calendarRepo) ListAccessible(ctx context.Context, userID int64) ([]CalendarAccess, error) {
	defer observeDB(ctx, "calendars.list_accessible")()
	rows, err := r.pool.QueryContext(ctx, listAccessibleCalendarsQuery, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []CalendarAccess
	for rows.Next() {
		var c CalendarAccess
		var nameLang, slug, description, descriptionLang, timezone, color sql.NullString
		var components pq.StringArray
		if err := rows.Scan(
			&c.ID, &c.UserID, &c.Name, &nameLang, &slug, &description, &descriptionLang, &timezone, &color, &components, &c.CTag, &c.CreatedAt, &c.UpdatedAt, &c.OwnerEmail, &c.Shared,
			&c.Privileges.Read, &c.Privileges.ReadFreeBusy, &c.Privileges.Write, &c.Privileges.WriteContent, &c.Privileges.WriteProperties, &c.Privileges.Bind, &c.Privileges.Unbind,
		); err != nil {
			return nil, err
		}
		c.NameLang = nullableString(nameLang)
		c.Slug = nullableString(slug)
		c.Description = nullableString(description)
		c.DescriptionLang = nullableString(descriptionLang)
		c.Timezone = nullableString(timezone)
		c.Color = nullableString(color)
		c.SupportedComponents = components
		c.PrivilegesResolved = true
		c.Privileges = c.Privileges.Normalized()
		c.Editor = c.Privileges.AllowsEventEditing()
		result = append(result, c)
	}
	return result, rows.Err()
}

func (r *calendarRepo) GetAccessible(ctx context.Context, calendarID, userID int64) (*CalendarAccess, error) {
	q := `
SELECT c.id, c.user_id, c.name, c.name_lang, c.slug, c.description, c.description_lang, c.timezone, c.color, c.supported_components, c.ctag, c.created_at, c.updated_at,
       u.primary_email as owner_email,
       CASE WHEN c.user_id = $2 THEN FALSE ELSE TRUE END as shared,
       CASE WHEN c.user_id = $2 THEN TRUE ELSE ` + calendarACLBooleanExpr("$2", "read", "all") + ` END as can_read,
       CASE WHEN c.user_id = $2 THEN TRUE ELSE ` + calendarACLBooleanExpr("$2", "read-free-busy", "read", "all") + ` END as can_read_free_busy,
       CASE WHEN c.user_id = $2 THEN TRUE ELSE ` + calendarACLBooleanExpr("$2", "write", "all") + ` END as can_write,
       CASE WHEN c.user_id = $2 THEN TRUE ELSE ` + calendarACLBooleanExpr("$2", "write-content", "write", "all") + ` END as can_write_content,
       CASE WHEN c.user_id = $2 THEN TRUE ELSE ` + calendarACLBooleanExpr("$2", "write-properties", "write", "all") + ` END as can_write_properties,
		CASE WHEN c.user_id = $2 THEN TRUE ELSE ` + calendarACLBooleanExpr("$2", "bind", "write", "all") + ` END as can_bind,
		CASE WHEN c.user_id = $2 THEN TRUE ELSE ` + calendarACLBooleanExpr("$2", "unbind", "write", "all") + ` END as can_unbind
FROM calendars c
JOIN users u ON u.id = c.user_id
WHERE c.id = $1
  AND (
      c.user_id = $2
      OR (
          c.user_id <> $2
          AND (` + calendarACLAnyAccessExpr("$2") + `
               OR ` + calendarObjectACLAnyAccessExpr("$2") + `)
      )
  )
`
	defer observeDB(ctx, "calendars.get_accessible")()
	var c CalendarAccess
	var nameLang, slug, description, descriptionLang, timezone, color sql.NullString
	var components pq.StringArray
	if err := r.pool.QueryRowContext(ctx, q, calendarID, userID).Scan(
		&c.ID, &c.UserID, &c.Name, &nameLang, &slug, &description, &descriptionLang, &timezone, &color, &components, &c.CTag, &c.CreatedAt, &c.UpdatedAt, &c.OwnerEmail, &c.Shared,
		&c.Privileges.Read, &c.Privileges.ReadFreeBusy, &c.Privileges.Write, &c.Privileges.WriteContent, &c.Privileges.WriteProperties, &c.Privileges.Bind, &c.Privileges.Unbind,
	); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	c.NameLang = nullableString(nameLang)
	c.Slug = nullableString(slug)
	c.Description = nullableString(description)
	c.DescriptionLang = nullableString(descriptionLang)
	c.Timezone = nullableString(timezone)
	c.Color = nullableString(color)
	c.SupportedComponents = components
	c.PrivilegesResolved = true
	c.Privileges = c.Privileges.Normalized()
	c.Editor = c.Privileges.AllowsEventEditing()
	return &c, nil
}

const createCalendarQuery = `INSERT INTO calendars (user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9) RETURNING id, user_id, name, name_lang, slug, description, description_lang, timezone, color, supported_components, ctag, created_at, updated_at`

func (r *calendarRepo) Create(ctx context.Context, cal Calendar) (*Calendar, error) {
	if err := inReadSnapshot(ctx); err != nil {
		return nil, err
	}
	defer observeDB(ctx, "calendars.create")()
	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := acquireDAVPathLocks(ctx, tx, collectionNamingLockPaths(CollectionKindCalendar, cal.Name, cal.Slug)...); err != nil {
		return nil, err
	}
	created, err := createCalendarTx(ctx, tx, cal)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return created, nil
}

func createCalendarTx(ctx context.Context, tx queryExecContext, cal Calendar) (*Calendar, error) {
	row := tx.QueryRowContext(ctx, createCalendarQuery, cal.UserID, cal.Name, cal.NameLang, cal.Slug, cal.Description, cal.DescriptionLang, cal.Timezone, cal.Color, nullableStringArray(cal.SupportedComponents))
	var created Calendar
	var nameLang, slug, description, descriptionLang, timezone, color sql.NullString
	var components pq.StringArray
	if err := row.Scan(&created.ID, &created.UserID, &created.Name, &nameLang, &slug, &description, &descriptionLang, &timezone, &color, &components, &created.CTag, &created.CreatedAt, &created.UpdatedAt); err != nil {
		if isCalendarSlugConflict(err) {
			return nil, ErrConflict
		}
		return nil, err
	}
	created.NameLang = nullableString(nameLang)
	created.Slug = nullableString(slug)
	created.Description = nullableString(description)
	created.DescriptionLang = nullableString(descriptionLang)
	created.Timezone = nullableString(timezone)
	created.Color = nullableString(color)
	created.SupportedComponents = components
	return &created, nil
}

// keepUnchangedNameLang keeps the language of a calendar's name in an UPDATE
// that sets the name to $1 and knows no language for it, unless the name
// changes: a language belongs to the value it was set with.
const keepUnchangedNameLang = `name_lang=CASE WHEN name=$1 THEN name_lang END`

func (r *calendarRepo) Update(ctx context.Context, userID, id int64, name string, description, timezone, color *string) error {
	const q = `UPDATE calendars SET name=$1, ` + keepUnchangedNameLang + `, description=$2, timezone=$3, color=$4, updated_at=NOW() WHERE id=$5 AND user_id=$6`
	defer observeDB(ctx, "calendars.update")()
	return renameCalendar(ctx, r.pool, calendarCollectionLockPath(id), name, q, name, description, timezone, color, id, userID)
}

func (r *calendarRepo) UpdateProperties(ctx context.Context, id int64, props CalendarProperties) error {
	const q = `UPDATE calendars SET name=$1, name_lang=$2, description=$3, description_lang=$4, timezone=$5, color=$6, updated_at=NOW() WHERE id=$7`
	defer observeDB(ctx, "calendars.update_properties")()
	return renameCalendar(ctx, r.pool, calendarCollectionLockPath(id), props.Name, q, props.Name, props.NameLang, props.Description, props.DescriptionLang, props.Timezone, props.Color, id)
}

func (r *calendarRepo) Rename(ctx context.Context, userID, id int64, name string) error {
	const q = `UPDATE calendars SET name=$1, ` + keepUnchangedNameLang + `, updated_at=NOW() WHERE id=$2 AND user_id=$3`
	defer observeDB(ctx, "calendars.rename")()
	return renameCalendar(ctx, r.pool, calendarCollectionLockPath(id), name, q, name, id, userID)
}

// renameCalendar runs query, a write giving the calendar at collectionPath
// the name name, ErrNotFound when it writes no row. It holds the calendar's
// path exclusively, and the new name's naming locks when the name changes
// (renameNamingPathsTx), as a PROPPATCH of the name does, so the rename waits
// for a write relying on a URL that names the calendar by its old name or
// would name it by its new one (URLBinding).
func renameCalendar(ctx context.Context, pool dbPool, collectionPath, name, query string, args ...any) error {
	return runNamingLockedTx(ctx, pool.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		naming, read, err := renameNamingPathsTx(ctx, tx, CollectionKindCalendar, collectionPath, name)
		if err != nil {
			return err
		}
		if err := acquireDAVPathLocks(ctx, tx, append(naming, collectionPath)...); err != nil {
			return err
		}
		if err := checkCollectionUnrenamedTx(ctx, tx, collectionPath, read); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return err
		}
		rows, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if rows == 0 {
			return ErrNotFound
		}
		return nil
	})
}

func (r *calendarRepo) Delete(ctx context.Context, userID, id int64) error {
	const q = `DELETE FROM calendars WHERE id=$1 AND user_id=$2`
	defer observeDB(ctx, "calendars.delete")()
	return deleteCollection(ctx, r.pool, calendarCollectionLockPath(id), q, id, userID)
}

// deleteCollection runs query, a delete of the collection at collectionPath,
// ErrNotFound when it deletes no row. It holds the collection's path and its
// naming locks exclusively (collectionNamingPathsTx), so the delete waits for
// a write relying on a URL whose segment names the collection, or that it
// keeps from naming another.
func deleteCollection(ctx context.Context, pool dbPool, collectionPath, query string, args ...any) error {
	return runNamingLockedTx(ctx, pool.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		naming, err := collectionNamingPathsTx(ctx, tx, collectionPath)
		if err != nil {
			return err
		}
		if err := acquireDAVPathLocks(ctx, tx, append(naming, collectionPath)...); err != nil {
			return err
		}
		if err := checkCollectionNamingTx(ctx, tx, collectionPath, naming); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, query, args...)
		if err != nil {
			return err
		}
		rows, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if rows == 0 {
			return ErrNotFound
		}
		return nil
	})
}

// eventRepo implements EventRepository.
type eventRepo struct {
	pool dbPool
}

// lockRepositoryCollectionsTx holds the collections a member write that does
// not come through DAV changes, the way a DAV write holds them: each
// collection's DAV path, then its row. The sync-stamp triggers read the
// collection when a member row is written, so the write has to wait out every
// other writer to the collection before it writes anything. A collection that
// does not exist is ErrNotFound.
func lockRepositoryCollectionsTx(ctx context.Context, tx *sql.Tx, table string, ids ...int64) error {
	lockPath := calendarCollectionLockPath
	if table == "address_books" {
		lockPath = addressBookCollectionLockPath
	}
	paths := make([]string, 0, len(ids))
	for _, id := range ids {
		paths = append(paths, lockPath(id))
	}
	if err := acquireDAVPathLocks(ctx, tx, paths...); err != nil {
		return err
	}
	if err := lockCollectionRowsTx(ctx, tx, table, ids...); err != nil {
		if errors.Is(err, ErrResourceStateChanged) {
			return ErrNotFound
		}
		return err
	}
	return nil
}

func (r *eventRepo) Upsert(ctx context.Context, event Event) (*Event, error) {
	var metadata EventWriteMetadata
	if event.WriteMetadata != nil {
		metadata = *event.WriteMetadata
	} else {
		metadata.Summary, metadata.Description, metadata.Location, metadata.DTStart, metadata.DTEnd, metadata.AllDay = parseICalFields(event.RawICAL)
		metadata.RecurrenceStart, metadata.RecurrenceUntil = recurrenceBoundsFromICal(event.RawICAL)
	}
	if event.ResourceName == "" {
		event.ResourceName = event.UID
	}

	const q = `
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, recurrence_start, recurrence_until, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())
ON CONFLICT (calendar_id, uid) DO UPDATE SET
        resource_name = EXCLUDED.resource_name,
        raw_ical = EXCLUDED.raw_ical,
        etag = EXCLUDED.etag,
        summary = EXCLUDED.summary,
        description = EXCLUDED.description,
        location = EXCLUDED.location,
        dtstart = EXCLUDED.dtstart,
        dtend = EXCLUDED.dtend,
        all_day = EXCLUDED.all_day,
        recurrence_start = EXCLUDED.recurrence_start,
        recurrence_until = EXCLUDED.recurrence_until,
        last_modified = NOW()
RETURNING id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified
`
	defer observeDB(ctx, "events.upsert")()
	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := lockRepositoryCollectionsTx(ctx, tx, "calendars", event.CalendarID); err != nil {
		return nil, err
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE calendar_id = $1 AND uid = $2)`, event.CalendarID, event.UID).Scan(&exists); err != nil {
		return nil, err
	}
	if !exists {
		if err := clearCreatedObjectDAVStateTx(ctx, tx, MemberStatePath(calendarCollectionLockPath(event.CalendarID), event.ResourceName)); err != nil {
			return nil, err
		}
	}
	row := tx.QueryRowContext(ctx, q, event.CalendarID, event.UID, event.ResourceName, event.RawICAL, event.ETag, metadata.Summary, metadata.Description, metadata.Location, metadata.DTStart, metadata.DTEnd, metadata.AllDay, metadata.RecurrenceStart, metadata.RecurrenceUntil)
	ev, err := scanEvent(row.Scan)
	if err != nil {
		if isEventResourceNameConflict(err) {
			return nil, ErrConflict
		}
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &ev, nil
}

func (r *eventRepo) DeleteByUID(ctx context.Context, calendarID int64, uid string) error {
	const q = `DELETE FROM events WHERE calendar_id=$1 AND uid=$2`
	defer observeDB(ctx, "events.delete_by_uid")()
	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockRepositoryCollectionsTx(ctx, tx, "calendars", calendarID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, q, calendarID, uid); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *eventRepo) GetByUID(ctx context.Context, calendarID int64, uid string) (*Event, error) {
	const q = `SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 AND uid=$2`
	defer observeDB(ctx, "events.get_by_uid")()
	row := r.pool.QueryRowContext(ctx, q, calendarID, uid)
	ev, err := scanEvent(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &ev, nil
}

func (r *eventRepo) GetByResourceName(ctx context.Context, calendarID int64, resourceName string) (*Event, error) {
	const q = `SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 AND resource_name=$2`
	defer observeDB(ctx, "events.get_by_resource_name")()
	row := r.pool.QueryRowContext(ctx, q, calendarID, resourceName)
	ev, err := scanEvent(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &ev, nil
}

func (r *eventRepo) ListByUIDs(ctx context.Context, calendarID int64, uids []string) ([]Event, error) {
	if len(uids) == 0 {
		return []Event{}, nil
	}
	const q = `SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 AND uid = ANY($2)`
	defer observeDB(ctx, "events.list_by_uids")()
	rows, err := r.pool.QueryContext(ctx, q, calendarID, pq.Array(uids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Event
	for rows.Next() {
		ev, err := scanEvent(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, ev)
	}
	return result, rows.Err()
}

func (r *eventRepo) ListForCalendar(ctx context.Context, calendarID int64) ([]Event, error) {
	const q = `SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 ORDER BY last_modified DESC`
	defer observeDB(ctx, "events.list_for_calendar")()
	rows, err := r.pool.QueryContext(ctx, q, calendarID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Event
	for rows.Next() {
		ev, err := scanEvent(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, ev)
	}
	return result, rows.Err()
}

// eventColumns is the canonical select list shared by event queries.
const eventColumns = `id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified`

// likeEscape escapes characters with special meaning in a LIKE/ILIKE pattern so
// user-supplied search text is matched literally (using the default '\' escape).
func likeEscape(s string) string {
	return strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(s)
}

// ListForCalendarFiltered returns calendar events matching f. Every query is
// scoped to a single calendar_id, so it never triggers a full table scan; date
// ranges use recurrence window indexes and text predicates run over that
// narrowed set.
func (r *eventRepo) ListForCalendarFiltered(ctx context.Context, calendarID int64, f EventFilter) ([]Event, error) {
	var sb strings.Builder
	sb.WriteString(`SELECT ` + eventColumns + ` FROM events WHERE calendar_id=$1`)
	args := []any{calendarID}
	placeholder := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	if f.Start != nil {
		// Keep events whose last instance ends at or after Start, which needs an
		// upper bound on the interval the object occupies. recurrence_until holds
		// that end for every recurring object (a far-future sentinel when it
		// cannot be computed), and dtend holds it for a non-recurring VEVENT
		// whose end no DURATION decides (icalpkg.StoredEventEnd).
		//
		// Nothing else does, so everything else falls to 'infinity' and stays a
		// candidate for the in-memory RFC 4791 §9.9 pass to judge. dtstart is
		// deliberately not in this list: an object's start is no bound on where
		// it ends, so reading it here drops a VEVENT written with DURATION --
		// which occupies time past dtstart that no column records -- along
		// with every VTODO, VJOURNAL and VFREEBUSY, which populate neither
		// column at all.
		sb.WriteString(` AND COALESCE(recurrence_until, dtend, 'infinity'::timestamptz) >= `)
		sb.WriteString(placeholder(f.Start.UTC()))
	}
	if f.End != nil {
		// Keep events whose earliest instance starts at or before End. recurrence_start
		// captures RDATEs and moved overrides that can occur before the master dtstart.
		// '-infinity' keeps an unbounded row for the same reason as above.
		sb.WriteString(` AND COALESCE(recurrence_start, dtstart, '-infinity'::timestamptz) <= `)
		sb.WriteString(placeholder(f.End.UTC()))
	}
	if f.Title != "" {
		sb.WriteString(` AND summary ILIKE `)
		sb.WriteString(placeholder("%" + likeEscape(f.Title) + "%"))
	}
	if f.Description != "" {
		sb.WriteString(` AND description ILIKE `)
		sb.WriteString(placeholder("%" + likeEscape(f.Description) + "%"))
	}
	if f.Location != "" {
		sb.WriteString(` AND location ILIKE `)
		sb.WriteString(placeholder("%" + likeEscape(f.Location) + "%"))
	}
	if f.Query != "" {
		p := placeholder("%" + likeEscape(f.Query) + "%")
		sb.WriteString(` AND (summary ILIKE `)
		sb.WriteString(p)
		sb.WriteString(` OR description ILIKE `)
		sb.WriteString(p)
		sb.WriteString(` OR location ILIKE `)
		sb.WriteString(p)
		sb.WriteString(`)`)
	}
	sb.WriteString(` ORDER BY dtstart ASC NULLS LAST, last_modified DESC`)
	if f.Limit > 0 {
		sb.WriteString(` LIMIT `)
		sb.WriteString(placeholder(f.Limit))
	}
	if f.Offset > 0 {
		sb.WriteString(` OFFSET `)
		sb.WriteString(placeholder(f.Offset))
	}

	defer observeDB(ctx, "events.list_for_calendar_filtered")()
	rows, err := r.pool.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Event
	for rows.Next() {
		ev, err := scanEvent(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, ev)
	}
	return result, rows.Err()
}

func (r *eventRepo) ListForCalendarPageAfter(ctx context.Context, calendarID, afterID int64, limit int, f EventFilter) ([]Event, error) {
	if limit <= 0 {
		return []Event{}, nil
	}
	q, args := calendarPageAfterQuery(eventColumns, calendarID, afterID, limit, f)
	defer observeDB(ctx, "events.list_for_calendar_page_after")()
	return queryMembers(ctx, r.pool, q, scanEvent, args...)
}

// ListMetadataForCalendarPageAfter reads the page ListForCalendarPageAfter
// reads, each event without its body.
func (r *eventRepo) ListMetadataForCalendarPageAfter(ctx context.Context, calendarID, afterID int64, limit int, f EventFilter) ([]Event, error) {
	if limit <= 0 {
		return []Event{}, nil
	}
	q, args := calendarPageAfterQuery(eventMetadataColumns, calendarID, afterID, limit, f)
	defer observeDB(ctx, "events.list_metadata_for_calendar_page_after")()
	return queryMembers(ctx, r.pool, q, scanEventMetadata, args...)
}

// calendarPageAfterQuery selects columns from the keyset page of a calendar's
// events after afterID that f narrows to, at most limit of them.
func calendarPageAfterQuery(columns string, calendarID, afterID int64, limit int, f EventFilter) (string, []any) {
	// The cursor is a row comparison rather than `id>$2`, which is what keeps
	// this page on idx_events_calendar_keyset. Spelled the plain way,
	// events_pkey answers the ORDER BY as well, and the planner costs a pkey
	// scan by assuming the calendar's rows are spread evenly through the id
	// range -- wrong in the expensive direction for a calendar holding a large
	// fraction of the table, where the scan discards every row belonging to
	// another calendar. A row comparison is not an index bound the primary key
	// can use at all.
	//
	// The equality beside it is what scopes the read to one calendar and may not
	// be dropped as a duplicate of the row comparison: `(calendar_id, id) >
	// ($1, $2)` also admits every row of every calendar whose id is higher,
	// which is another user's collection.
	//
	// The two together are one index bound, so the equality costs nothing.
	var sb strings.Builder
	sb.WriteString(`SELECT ` + columns + ` FROM events WHERE calendar_id=$1 AND (calendar_id, id) > ($1, $2)`)
	args := []any{calendarID, afterID}
	placeholder := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	if f.Start != nil {
		sb.WriteString(` AND COALESCE(recurrence_until, dtend, 'infinity'::timestamptz) >= `)
		sb.WriteString(placeholder(f.Start.UTC()))
	}
	if f.End != nil {
		sb.WriteString(` AND COALESCE(recurrence_start, dtstart, '-infinity'::timestamptz) <= `)
		sb.WriteString(placeholder(f.End.UTC()))
	}
	if f.Title != "" {
		sb.WriteString(` AND summary ILIKE `)
		sb.WriteString(placeholder("%" + likeEscape(f.Title) + "%"))
	}
	if f.Description != "" {
		sb.WriteString(` AND description ILIKE `)
		sb.WriteString(placeholder("%" + likeEscape(f.Description) + "%"))
	}
	if f.Location != "" {
		sb.WriteString(` AND location ILIKE `)
		sb.WriteString(placeholder("%" + likeEscape(f.Location) + "%"))
	}
	if f.Query != "" {
		p := placeholder("%" + likeEscape(f.Query) + "%")
		sb.WriteString(` AND (summary ILIKE `)
		sb.WriteString(p)
		sb.WriteString(` OR description ILIKE `)
		sb.WriteString(p)
		sb.WriteString(` OR location ILIKE `)
		sb.WriteString(p)
		sb.WriteString(`)`)
	}
	// The sort key names the leading column so the index provides the order.
	// With calendar_id fixed by the equality the two spellings select the same
	// rows in the same order.
	sb.WriteString(` ORDER BY calendar_id ASC, id ASC LIMIT `)
	sb.WriteString(placeholder(limit))
	return sb.String(), args
}

func (r *eventRepo) ListForCalendarPaginated(ctx context.Context, calendarID int64, limit, offset int) (*PaginatedResult[Event], error) {
	defer observeDB(ctx, "events.list_for_calendar_paginated")()

	// Get total count
	var totalCount int
	countQ := `SELECT COUNT(*) FROM events WHERE calendar_id=$1`
	if err := r.pool.QueryRowContext(ctx, countQ, calendarID).Scan(&totalCount); err != nil {
		return nil, err
	}

	const q = `SELECT id, calendar_id, uid, resource_name, raw_ical, etag, summary, description, location, dtstart, dtend, all_day, last_modified FROM events WHERE calendar_id=$1 ORDER BY last_modified DESC LIMIT $2 OFFSET $3`
	rows, err := r.pool.QueryContext(ctx, q, calendarID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []Event
	for rows.Next() {
		ev, err := scanEvent(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, ev)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return &PaginatedResult[Event]{
		Items:      items,
		TotalCount: totalCount,
		Limit:      limit,
		Offset:     offset,
	}, nil
}

// ListRecentByUser walks each calendar the user owns or holds a collection
// grant on newest first along idx_events_change_stream, at most limit readable
// events each, adds the events reachable through their own grant entries, and
// keeps the newest limit of those: every event the access predicate admits is
// in one of the two sets, so the newest limit of them are too. Events modified
// at the same instant are ordered by id, newest first, so a larger limit
// extends a smaller one.
func (r *eventRepo) ListRecentByUser(ctx context.Context, userID int64, limit int) ([]Event, error) {
	readable := `c.user_id = $1
                   OR (
                       c.user_id <> $1
                       AND ` + calendarEventACLAllowsWithCollectionFallbackExpr("$1", "read", "all") + `
                   )`
	q := `
SELECT e.id, e.calendar_id, e.uid, e.resource_name, e.raw_ical, e.etag, e.summary, e.description, e.location, e.dtstart, e.dtend, e.all_day, e.last_modified
FROM (
    SELECT candidate.id, candidate.last_modified
    FROM (
        SELECT recent.id, recent.last_modified
        FROM calendars c
        CROSS JOIN LATERAL (
            SELECT e.id, e.last_modified
            FROM events e
            WHERE e.calendar_id = c.id
              AND (` + readable + `)
            ORDER BY e.last_modified DESC, e.id DESC
            LIMIT $2
        ) recent
        WHERE c.id IN (
                  SELECT owned.id FROM calendars owned WHERE owned.user_id = $1
                  UNION ALL
                  ` + aclGrantedCollectionIDsExpr("/dav/calendars/", "$1") + `
              )
        UNION
        SELECT e.id, e.last_modified
        FROM events e
        JOIN calendars c ON c.id = e.calendar_id
        WHERE e.id IN (` + calendarObjectGrantedEventsExpr("ge.id", "$1") + `)
          AND (` + readable + `)
    ) candidate
    ORDER BY candidate.last_modified DESC, candidate.id DESC
    LIMIT $2
) newest
JOIN events e ON e.id = newest.id
ORDER BY e.last_modified DESC, e.id DESC
`
	defer observeDB(ctx, "events.list_recent_by_user")()
	rows, err := r.pool.QueryContext(ctx, q, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Event
	for rows.Next() {
		ev, err := scanEvent(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, ev)
	}
	return result, rows.Err()
}

func (r *eventRepo) MaxLastModified(ctx context.Context, calendarID int64) (time.Time, error) {
	const q = `SELECT COALESCE(MAX(last_modified), '1970-01-01T00:00:00Z') FROM events WHERE calendar_id=$1`
	defer observeDB(ctx, "events.max_last_modified")()
	var ts time.Time
	if err := r.pool.QueryRowContext(ctx, q, calendarID).Scan(&ts); err != nil {
		return time.Time{}, err
	}
	return ts.UTC(), nil
}

func (r *eventRepo) MoveToCalendar(ctx context.Context, fromCalendarID, toCalendarID int64, uid, destResourceName string) error {
	defer observeDB(ctx, "events.move_to_calendar")()

	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockRepositoryCollectionsTx(ctx, tx, "calendars", fromCalendarID, toCalendarID); err != nil {
		return err
	}

	if err := moveEventTx(ctx, tx, fromCalendarID, toCalendarID, uid, destResourceName); err != nil {
		return err
	}
	return tx.Commit()
}

func moveEventTx(ctx context.Context, tx queryExecContext, fromCalendarID, toCalendarID int64, uid, destResourceName string) error {
	if destResourceName == "" {
		destResourceName = uid
	}

	const selectQ = `SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`
	var sourceResourceName string
	if err := tx.QueryRowContext(ctx, selectQ, fromCalendarID, uid).Scan(&sourceResourceName); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if fromCalendarID != toCalendarID {
		const existingDestQ = `SELECT resource_name FROM events WHERE calendar_id=$1 AND uid=$2`
		var existingDestResourceName string
		switch err := tx.QueryRowContext(ctx, existingDestQ, toCalendarID, uid).Scan(&existingDestResourceName); {
		case err == nil:
			if existingDestResourceName != "" && existingDestResourceName != destResourceName {
				return ErrConflict
			}
		case errors.Is(err, sql.ErrNoRows):
		default:
			return err
		}
	}

	const deleteDestByNameQ = `DELETE FROM events WHERE calendar_id=$1 AND resource_name=$2 AND uid<>$3`
	if _, err := tx.ExecContext(ctx, deleteDestByNameQ, toCalendarID, destResourceName, uid); err != nil {
		return err
	}
	if fromCalendarID != toCalendarID {
		const deleteDestByUIDQ = `DELETE FROM events WHERE calendar_id=$1 AND uid=$2`
		if _, err := tx.ExecContext(ctx, deleteDestByUIDQ, toCalendarID, uid); err != nil {
			return err
		}
	}

	const moveQuery = `UPDATE events SET calendar_id=$1, resource_name=$2, last_modified=NOW() WHERE calendar_id=$3 AND uid=$4`
	result, err := tx.ExecContext(ctx, moveQuery, toCalendarID, destResourceName, fromCalendarID, uid)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}

	if fromCalendarID == toCalendarID {
		if sourceResourceName != destResourceName {
			const tombstoneQuery = `INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('event', $1, $2, $3)`
			if _, err := tx.ExecContext(ctx, tombstoneQuery, fromCalendarID, uid, sourceResourceName); err != nil {
				return err
			}
		}
		return nil
	}

	const tombstoneQuery = `INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('event', $1, $2, $3)`
	if _, err := tx.ExecContext(ctx, tombstoneQuery, fromCalendarID, uid, sourceResourceName); err != nil {
		return err
	}

	const incrementCtagQuery = `UPDATE calendars SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`
	if _, err := tx.ExecContext(ctx, incrementCtagQuery, fromCalendarID); err != nil {
		return err
	}

	return nil
}

// addressBookRepo implements AddressBookRepository.
type addressBookRepo struct {
	pool dbPool
}

// IsDataError reports whether err is PostgreSQL refusing a value it cannot
// store (SQLSTATE class 22) or one past a limit such as the index entry size
// (class 54), as opposed to the database being unavailable.
func IsDataError(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && (pqErr.Code.Class() == "22" || pqErr.Code.Class() == "54")
}

// IsUnavailable reports whether err shows the database could not serve the
// request at all -- unreachable, dropping the connection, refusing another
// client, or shutting down or starting up -- rather than failing one
// statement. Such a failure says nothing about the request and may clear if
// the request is retried.
func IsUnavailable(err error) bool {
	if isConnError(err) {
		return true
	}
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) {
		return false
	}
	switch pqErr.Code {
	case "53300", "57P01", "57P02", "57P03":
		return true
	}
	return pqErr.Code.Class() == "08"
}

// IsQueryCanceled reports whether err is PostgreSQL canceling a statement
// (SQLSTATE 57014). lib/pq reports a query whose context ended that way rather
// than with an error wrapping context.Canceled, but PostgreSQL raises the same
// code when statement_timeout expires, so it shows the caller's cancellation
// only alongside a context the caller knows was canceled.
func IsQueryCanceled(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "57014"
}

// isMissingCollection reports whether err is a member insert failing the
// named foreign key to its collection, which means the collection was removed.
func isMissingCollection(err error, constraint string) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "23503" && pqErr.Constraint == constraint
}

func isAddressBookNameConflict(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == "idx_address_books_user_name_lower"
}

// isCalendarSlugConflict reports whether err is the unique violation of a
// calendar slug another of the user's calendars already holds.
func isCalendarSlugConflict(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == "calendars_slug_ci_unique"
}

func isContactResourceNameConflict(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == "idx_contacts_resource_name"
}

func isContactIdentityConflict(err error) bool {
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) || pqErr.Code != "23505" {
		return false
	}
	return pqErr.Constraint == "idx_contacts_resource_name" || pqErr.Constraint == "contacts_address_book_id_uid_key"
}

func isEventResourceNameConflict(err error) bool {
	var pqErr *pq.Error
	return errors.As(err, &pqErr) && pqErr.Code == "23505" && pqErr.Constraint == "events_calendar_resource_name_unique"
}

func isEventIdentityConflict(err error) bool {
	var pqErr *pq.Error
	if !errors.As(err, &pqErr) || pqErr.Code != "23505" {
		return false
	}
	return pqErr.Constraint == "events_calendar_resource_name_unique" ||
		pqErr.Constraint == "events_calendar_id_uid_key"
}

// addressBookColumns are the columns scanAddressBook reads, in its order.
const addressBookColumns = `id, user_id, name, display_name, display_name_lang, description, description_lang, ctag, created_at, updated_at`

// scanAddressBook reads one row of addressBookColumns through scan.
func scanAddressBook(scan func(dest ...any) error) (AddressBook, error) {
	var book AddressBook
	var displayName, displayNameLang, description, descriptionLang sql.NullString
	if err := scan(&book.ID, &book.UserID, &book.Name, &displayName, &displayNameLang, &description, &descriptionLang, &book.CTag, &book.CreatedAt, &book.UpdatedAt); err != nil {
		return AddressBook{}, err
	}
	book.DisplayName = nullableString(displayName)
	book.DisplayNameLang = nullableString(displayNameLang)
	book.Description = nullableString(description)
	book.DescriptionLang = nullableString(descriptionLang)
	return book, nil
}

func (r *addressBookRepo) ListByUser(ctx context.Context, userID int64) ([]AddressBook, error) {
	const q = `SELECT ` + addressBookColumns + ` FROM address_books WHERE user_id=$1 ORDER BY created_at`
	defer observeDB(ctx, "address_books.list_by_user")()
	rows, err := r.pool.QueryContext(ctx, q, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []AddressBook
	for rows.Next() {
		book, err := scanAddressBook(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, book)
	}
	return result, rows.Err()
}

func (r *addressBookRepo) ListAccessible(ctx context.Context, userID int64) ([]AddressBook, error) {
	q := `
SELECT b.id, b.user_id, b.name, b.display_name, b.display_name_lang, b.description, b.description_lang, b.ctag, b.created_at, b.updated_at
FROM address_books b
WHERE b.id IN (
          SELECT owned.id FROM address_books owned WHERE owned.user_id = $1
          UNION ALL
          ` + aclGrantedCollectionIDsExpr("/dav/addressbooks/", "$1") + `
          UNION ALL
          SELECT gc.address_book_id
          FROM acl_entries g
          JOIN contacts gc ON gc.object_acl_path = g.resource_path
          WHERE g.principal_href IN ` + aclPrincipalListExpr("$1") + `
            AND g.is_grant = TRUE
      )
  AND (
      b.user_id=$1
      OR (
          b.user_id<>$1
          AND (
              ` + addressBookACLBooleanExpr("$1", "read", "all") + `
              OR EXISTS (
                  SELECT 1
                  FROM acl_entries g0
                  JOIN contacts c ON c.address_book_id=b.id AND c.object_acl_path=g0.resource_path
                  WHERE g0.principal_href IN ` + aclPrincipalListExpr("$1") + `
                    AND g0.is_grant=TRUE
                    AND g0.privilege IN ('read', 'all')
                    AND ` + contactACLBooleanExpr("$1", "read", "all") + `
              )
          )
      )
  )
ORDER BY (b.user_id<>$1), COALESCE(b.display_name, b.name)`
	defer observeDB(ctx, "address_books.list_accessible")()
	rows, err := r.pool.QueryContext(ctx, q, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []AddressBook
	for rows.Next() {
		book, err := scanAddressBook(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, book)
	}
	return result, rows.Err()
}

func (r *addressBookRepo) GetByID(ctx context.Context, id int64) (*AddressBook, error) {
	const q = `SELECT ` + addressBookColumns + ` FROM address_books WHERE id=$1`
	defer observeDB(ctx, "address_books.get_by_id")()
	book, err := scanAddressBook(r.pool.QueryRowContext(ctx, q, id).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &book, nil
}

const createAddressBookQuery = `INSERT INTO address_books (user_id, name, display_name, display_name_lang, description, description_lang) VALUES ($1, $2, $3, $4, $5, $6) RETURNING ` + addressBookColumns

func (r *addressBookRepo) Create(ctx context.Context, book AddressBook) (*AddressBook, error) {
	if err := inReadSnapshot(ctx); err != nil {
		return nil, err
	}
	defer observeDB(ctx, "address_books.create")()
	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := lockAddressBookCreationTx(ctx, tx, book.UserID); err != nil {
		return nil, err
	}
	created, err := scanCreatedAddressBook(tx.QueryRowContext(ctx, createAddressBookQuery, book.UserID, book.Name, book.DisplayName, book.DisplayNameLang, book.Description, book.DescriptionLang).Scan)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return created, nil
}

// lockAddressBookCreationTx takes, for a new address book of userID, the
// user's pending path exclusively and its ancestors shared, as a DAV MKCOL of
// one does through its pending path below it. A write relying on the state
// the birthday calendar is generated from holds that path shared until it
// commits (addressBooksStatePaths), so the book is not added under it. No
// path is built from the book's name, which may spell one above or below.
func lockAddressBookCreationTx(ctx context.Context, tx execContext, userID int64) error {
	pending := strings.TrimSuffix(pendingAddressBookLockPathPrefix(userID), "/")
	locks := davPathLockSet(nil, []string{pending})
	for i := range locks {
		locks[i].exclusive = locks[i].path == pending
	}
	return acquireDAVPathLockList(ctx, tx, locks)
}

// scanCreatedAddressBook reads the row createAddressBookQuery returns through
// scan, mapping a name taken by another of the owner's books to ErrConflict.
func scanCreatedAddressBook(scan func(dest ...any) error) (*AddressBook, error) {
	created, err := scanAddressBook(scan)
	if err != nil {
		if isAddressBookNameConflict(err) {
			return nil, ErrConflict
		}
		return nil, err
	}
	return &created, nil
}

// UpdateProperties sets the book's display name and description, with their
// languages, as a PROPPATCH does; the book keeps its name and so its URL.
func (r *addressBookRepo) UpdateProperties(ctx context.Context, id int64, props AddressBookProperties) error {
	const q = `UPDATE address_books SET display_name=$1, display_name_lang=$2, description=$3, description_lang=$4, updated_at=NOW() WHERE id=$5`
	defer observeDB(ctx, "address_books.update_properties")()
	res, err := r.pool.ExecContext(ctx, q, props.DisplayName, props.DisplayNameLang, props.Description, props.DescriptionLang, id)
	if err != nil {
		return err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *addressBookRepo) Delete(ctx context.Context, userID, id int64) error {
	const q = `DELETE FROM address_books WHERE id=$1 AND user_id=$2`
	defer observeDB(ctx, "address_books.delete")()
	return deleteCollection(ctx, r.pool, addressBookCollectionLockPath(id), q, id, userID)
}

// contactRepo implements ContactRepository.
type contactRepo struct {
	pool dbPool
}

func (r *contactRepo) Upsert(ctx context.Context, contact Contact) (*Contact, error) {
	// Parse vCard to extract fields
	displayName, primaryEmail, birthday := parseVCardFields(contact.RawVCard)
	if contact.ResourceName == "" {
		contact.ResourceName = contact.UID
	}

	const q = `
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
ON CONFLICT (address_book_id, uid) DO UPDATE SET
        resource_name = EXCLUDED.resource_name,
        raw_vcard = EXCLUDED.raw_vcard,
        etag = EXCLUDED.etag,
        display_name = EXCLUDED.display_name,
        primary_email = EXCLUDED.primary_email,
        birthday = EXCLUDED.birthday,
        last_modified = NOW()
RETURNING id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified
`
	defer observeDB(ctx, "contacts.upsert")()
	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := lockRepositoryCollectionsTx(ctx, tx, "address_books", contact.AddressBookID); err != nil {
		return nil, err
	}
	row := tx.QueryRowContext(ctx, q, contact.AddressBookID, contact.UID, contact.ResourceName, contact.RawVCard, contact.ETag, displayName, primaryEmail, birthday)
	c, err := scanContact(row.Scan)
	if err != nil {
		if isContactResourceNameConflict(err) {
			return nil, ErrConflict
		}
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (r *contactRepo) DeleteByUID(ctx context.Context, addressBookID int64, uid string) error {
	const q = `DELETE FROM contacts WHERE address_book_id=$1 AND uid=$2`
	defer observeDB(ctx, "contacts.delete_by_uid")()
	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockRepositoryCollectionsTx(ctx, tx, "address_books", addressBookID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, q, addressBookID, uid); err != nil {
		return err
	}
	return tx.Commit()
}

func (r *contactRepo) MoveToAddressBook(ctx context.Context, fromAddressBookID, toAddressBookID int64, uid, destResourceName string) error {
	defer observeDB(ctx, "contacts.move_to_address_book")()

	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := lockRepositoryCollectionsTx(ctx, tx, "address_books", fromAddressBookID, toAddressBookID); err != nil {
		return err
	}

	if err := moveContactTx(ctx, tx, fromAddressBookID, toAddressBookID, uid, destResourceName); err != nil {
		return err
	}
	return tx.Commit()
}

func moveContactTx(ctx context.Context, tx queryExecContext, fromAddressBookID, toAddressBookID int64, uid, destResourceName string) error {
	if destResourceName == "" {
		destResourceName = uid
	}

	const selectQ = `SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`
	var sourceResourceName string
	if err := tx.QueryRowContext(ctx, selectQ, fromAddressBookID, uid).Scan(&sourceResourceName); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		return err
	}
	if fromAddressBookID != toAddressBookID {
		var existingDestResourceName string
		switch err := tx.QueryRowContext(ctx, selectQ, toAddressBookID, uid).Scan(&existingDestResourceName); {
		case err == nil:
			if existingDestResourceName != "" && existingDestResourceName != destResourceName {
				return ErrConflict
			}
		case errors.Is(err, sql.ErrNoRows):
		default:
			return err
		}
	}

	const deleteDestByNameQ = `DELETE FROM contacts WHERE address_book_id=$1 AND resource_name=$2 AND uid<>$3`
	if _, err := tx.ExecContext(ctx, deleteDestByNameQ, toAddressBookID, destResourceName, uid); err != nil {
		return err
	}

	if fromAddressBookID != toAddressBookID {
		const deleteDestByUIDQ = `DELETE FROM contacts WHERE address_book_id=$1 AND uid=$2`
		if _, err := tx.ExecContext(ctx, deleteDestByUIDQ, toAddressBookID, uid); err != nil {
			return err
		}
	}

	const moveQuery = `UPDATE contacts SET address_book_id=$1, resource_name=$2, last_modified=NOW() WHERE address_book_id=$3 AND uid=$4`
	result, err := tx.ExecContext(ctx, moveQuery, toAddressBookID, destResourceName, fromAddressBookID, uid)
	if err != nil {
		return err
	}
	rows, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if rows == 0 {
		return ErrNotFound
	}

	if fromAddressBookID == toAddressBookID {
		if sourceResourceName != destResourceName {
			const tombstoneQuery = `INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`
			if _, err := tx.ExecContext(ctx, tombstoneQuery, fromAddressBookID, uid, sourceResourceName); err != nil {
				return err
			}
		}
		return nil
	}

	const tombstoneQuery = `INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`
	if _, err := tx.ExecContext(ctx, tombstoneQuery, fromAddressBookID, uid, sourceResourceName); err != nil {
		return err
	}

	const incrementCtagQuery = `UPDATE address_books SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`
	if _, err := tx.ExecContext(ctx, incrementCtagQuery, fromAddressBookID); err != nil {
		return err
	}

	return nil
}

func (r *contactRepo) GetByUID(ctx context.Context, addressBookID int64, uid string) (*Contact, error) {
	const q = `SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 AND uid=$2`
	defer observeDB(ctx, "contacts.get_by_uid")()
	row := r.pool.QueryRowContext(ctx, q, addressBookID, uid)
	c, err := scanContact(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &c, nil
}

func (r *contactRepo) ListForBook(ctx context.Context, addressBookID int64) ([]Contact, error) {
	const q = `SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 ORDER BY last_modified DESC`
	defer observeDB(ctx, "contacts.list_for_book")()
	rows, err := r.pool.QueryContext(ctx, q, addressBookID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Contact
	for rows.Next() {
		c, err := scanContact(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (r *contactRepo) ListForBookPageAfter(ctx context.Context, addressBookID, afterID int64, limit int) ([]Contact, error) {
	if limit <= 0 {
		return []Contact{}, nil
	}
	// The collection equality scopes the read and the row comparison pins the
	// keyset index; ListForCalendarPageAfter carries why neither may be dropped.
	const q = `SELECT ` + contactColumns + ` FROM contacts WHERE address_book_id=$1 AND (address_book_id, id) > ($1, $2) ORDER BY address_book_id ASC, id ASC LIMIT $3`
	defer observeDB(ctx, "contacts.list_for_book_page_after")()
	rows, err := r.pool.QueryContext(ctx, q, addressBookID, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var result []Contact
	for rows.Next() {
		contact, err := scanContact(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, contact)
	}
	return result, rows.Err()
}

// contactColumns is the canonical select list shared by contact queries.
const contactColumns = `id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified`

// ListForBookFiltered returns contacts in an address book matching f. Every
// query is scoped to a single address_book_id (served by the
// (address_book_id, display_name) index), so it never triggers a full table
// scan; text predicates run over that narrowed set.
func (r *contactRepo) ListForBookFiltered(ctx context.Context, addressBookID int64, f ContactFilter) ([]Contact, error) {
	var sb strings.Builder
	sb.WriteString(`SELECT ` + contactColumns + ` FROM contacts WHERE address_book_id=$1`)
	args := []any{addressBookID}
	placeholder := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	if f.Name != "" {
		sb.WriteString(` AND display_name ILIKE `)
		sb.WriteString(placeholder("%" + likeEscape(f.Name) + "%"))
	}
	if f.Email != "" {
		sb.WriteString(` AND primary_email ILIKE `)
		sb.WriteString(placeholder("%" + likeEscape(f.Email) + "%"))
	}
	if f.Query != "" {
		p := placeholder("%" + likeEscape(f.Query) + "%")
		sb.WriteString(` AND (display_name ILIKE `)
		sb.WriteString(p)
		sb.WriteString(` OR primary_email ILIKE `)
		sb.WriteString(p)
		sb.WriteString(`)`)
	}
	sb.WriteString(` ORDER BY LOWER(COALESCE(display_name, '')) ASC, id ASC`)
	if f.Limit > 0 {
		sb.WriteString(` LIMIT `)
		sb.WriteString(placeholder(f.Limit))
	}
	if f.Offset > 0 {
		sb.WriteString(` OFFSET `)
		sb.WriteString(placeholder(f.Offset))
	}

	defer observeDB(ctx, "contacts.list_for_book_filtered")()
	rows, err := r.pool.QueryContext(ctx, sb.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Contact
	for rows.Next() {
		c, err := scanContact(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (r *contactRepo) ListForBookPaginated(ctx context.Context, addressBookID int64, limit, offset int) (*PaginatedResult[Contact], error) {
	defer observeDB(ctx, "contacts.list_for_book_paginated")()

	// Get total count
	var totalCount int
	countQ := `SELECT COUNT(*) FROM contacts WHERE address_book_id=$1`
	if err := r.pool.QueryRowContext(ctx, countQ, addressBookID).Scan(&totalCount); err != nil {
		return nil, err
	}

	const q = `SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 ORDER BY LOWER(COALESCE(display_name, '')) ASC, id ASC LIMIT $2 OFFSET $3`
	rows, err := r.pool.QueryContext(ctx, q, addressBookID, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var items []Contact
	for rows.Next() {
		c, err := scanContact(rows.Scan)
		if err != nil {
			return nil, err
		}
		items = append(items, c)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	return &PaginatedResult[Contact]{
		Items:      items,
		TotalCount: totalCount,
		Limit:      limit,
		Offset:     offset,
	}, nil
}

func (r *contactRepo) ListRecentByUser(ctx context.Context, userID int64, limit int) ([]Contact, error) {
	const q = `
SELECT c.id, c.address_book_id, c.uid, c.resource_name, c.raw_vcard, c.etag, c.display_name, c.primary_email, c.birthday, c.last_modified
FROM contacts c
JOIN address_books ab ON ab.id = c.address_book_id
WHERE ab.user_id = $1
ORDER BY c.last_modified DESC
LIMIT $2
`
	defer observeDB(ctx, "contacts.list_recent_by_user")()
	rows, err := r.pool.QueryContext(ctx, q, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Contact
	for rows.Next() {
		c, err := scanContact(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

func (r *contactRepo) MaxLastModified(ctx context.Context, addressBookID int64) (time.Time, error) {
	const q = `SELECT COALESCE(MAX(last_modified), '1970-01-01T00:00:00Z') FROM contacts WHERE address_book_id=$1`
	defer observeDB(ctx, "contacts.max_last_modified")()
	var ts time.Time
	if err := r.pool.QueryRowContext(ctx, q, addressBookID).Scan(&ts); err != nil {
		return time.Time{}, err
	}
	return ts.UTC(), nil
}

// ListWithBirthdaysByUserLimit is that set truncated to limit rows. The set
// spans every address book the user owns, so no column orders it within one
// collection and a keyset page would rescan it per page; a caller bounding the
// read asks for one row more than it will accept instead.
//
// The contacts are read without their stored vCards: what a birthday is
// generated or listed from is the derived display name and birthday columns
// beside the card's identity, so RawVCard is left empty and a user's whole
// set costs its metadata rather than every card's body.
func (r *contactRepo) ListWithBirthdaysByUserLimit(ctx context.Context, userID int64, limit int) ([]Contact, error) {
	if limit <= 0 {
		return []Contact{}, nil
	}
	const q = `
SELECT c.id, c.address_book_id, c.uid, c.resource_name, '' AS raw_vcard, c.etag, c.display_name, c.primary_email, c.birthday, c.last_modified
FROM contacts c
JOIN address_books ab ON ab.id = c.address_book_id
WHERE ab.user_id = $1 AND c.birthday IS NOT NULL
ORDER BY c.display_name
LIMIT $2
`
	defer observeDB(ctx, "contacts.list_with_birthdays_by_user_limit")()
	rows, err := r.pool.QueryContext(ctx, q, userID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Contact
	for rows.Next() {
		c, err := scanContact(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, c)
	}
	return result, rows.Err()
}

// GetBirthdayContact is one row of ListWithBirthdaysByUserLimit's set, read
// with the same projection; the join establishes the user's ownership.
func (r *contactRepo) GetBirthdayContact(ctx context.Context, userID, addressBookID int64, uid string) (*Contact, error) {
	const q = `
SELECT c.id, c.address_book_id, c.uid, c.resource_name, '' AS raw_vcard, c.etag, c.display_name, c.primary_email, c.birthday, c.last_modified
FROM contacts c
JOIN address_books ab ON ab.id = c.address_book_id
WHERE ab.user_id = $1 AND c.address_book_id = $2 AND c.uid = $3 AND c.birthday IS NOT NULL
`
	defer observeDB(ctx, "contacts.get_birthday_contact")()
	c, err := scanContact(r.pool.QueryRowContext(ctx, q, userID, addressBookID, uid).Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &c, nil
}

func (r *contactRepo) GetByResourceName(ctx context.Context, addressBookID int64, resourceName string) (*Contact, error) {
	const q = `SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 AND resource_name=$2`
	defer observeDB(ctx, "contacts.get_by_resource_name")()
	row := r.pool.QueryRowContext(ctx, q, addressBookID, resourceName)
	c, err := scanContact(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &c, nil
}

func (r *contactRepo) CopyToAddressBook(ctx context.Context, fromAddressBookID, toAddressBookID int64, uid, destResourceName, newETag string) (*Contact, error) {
	defer observeDB(ctx, "contacts.copy_to_address_book")()

	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if err := lockRepositoryCollectionsTx(ctx, tx, "address_books", fromAddressBookID, toAddressBookID); err != nil {
		return nil, err
	}

	const selectQ = `SELECT id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified FROM contacts WHERE address_book_id=$1 AND uid=$2`
	row := tx.QueryRowContext(ctx, selectQ, fromAddressBookID, uid)
	src, err := scanContact(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}

	if destResourceName == "" {
		destResourceName = src.ResourceName
		if destResourceName == "" {
			destResourceName = src.UID
		}
	}

	const existingDestQ = `SELECT resource_name FROM contacts WHERE address_book_id=$1 AND uid=$2`
	var existingDestResourceName string
	switch err := tx.QueryRowContext(ctx, existingDestQ, toAddressBookID, src.UID).Scan(&existingDestResourceName); {
	case err == nil:
	case errors.Is(err, sql.ErrNoRows):
		existingDestResourceName = ""
	default:
		return nil, err
	}

	const deleteDestByNameQ = `DELETE FROM contacts WHERE address_book_id=$1 AND resource_name=$2 AND uid<>$3`
	if _, err := tx.ExecContext(ctx, deleteDestByNameQ, toAddressBookID, destResourceName, src.UID); err != nil {
		return nil, err
	}
	if existingDestResourceName != "" && existingDestResourceName != destResourceName {
		const tombstoneQuery = `INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name) VALUES ('contact', $1, $2, $3)`
		if _, err := tx.ExecContext(ctx, tombstoneQuery, toAddressBookID, src.UID, existingDestResourceName); err != nil {
			return nil, err
		}
	}

	const insertQ = `
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
ON CONFLICT (address_book_id, uid) DO UPDATE SET
        resource_name = EXCLUDED.resource_name,
        raw_vcard = EXCLUDED.raw_vcard,
        etag = EXCLUDED.etag,
        display_name = EXCLUDED.display_name,
        primary_email = EXCLUDED.primary_email,
        birthday = EXCLUDED.birthday,
        last_modified = NOW()
RETURNING id, address_book_id, uid, resource_name, raw_vcard, etag, display_name, primary_email, birthday, last_modified
`
	insertRow := tx.QueryRowContext(ctx, insertQ, toAddressBookID, src.UID, destResourceName, src.RawVCard, newETag, src.DisplayName, src.PrimaryEmail, src.Birthday)
	c, err := scanContact(insertRow.Scan)
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &c, nil
}

// appPasswordRepo implements AppPasswordRepository.
type appPasswordRepo struct {
	pool dbPool
}

func (r *appPasswordRepo) Create(ctx context.Context, token AppPassword) (*AppPassword, error) {
	const q = `
INSERT INTO app_passwords (user_id, label, token_hash, digest_md5_ha1, digest_sha256_ha1, expires_at)
VALUES ($1, $2, $3, $4, $5, $6)
RETURNING id, user_id, label, token_hash, digest_md5_ha1, digest_sha256_ha1, created_at, expires_at, revoked_at, last_used_at
`
	if err := inReadSnapshot(ctx); err != nil {
		return nil, err
	}
	defer observeDB(ctx, "app_passwords.create")()
	row := r.pool.QueryRowContext(ctx, q, token.UserID, token.Label, token.TokenHash, token.DigestMD5HA1, token.DigestSHA256HA1, token.ExpiresAt)
	t, err := scanAppPassword(row.Scan)
	if err != nil {
		return nil, err
	}
	return &t, nil
}

func (r *appPasswordRepo) FindValidByUser(ctx context.Context, userID int64) ([]AppPassword, error) {
	const q = `
SELECT id, user_id, label, token_hash, digest_md5_ha1, digest_sha256_ha1, created_at, expires_at, revoked_at, last_used_at
FROM app_passwords
WHERE user_id=$1 AND revoked_at IS NULL AND (expires_at IS NULL OR expires_at > NOW())
ORDER BY created_at DESC
`
	defer observeDB(ctx, "app_passwords.find_valid_by_user")()
	rows, err := r.pool.QueryContext(ctx, q, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []AppPassword
	for rows.Next() {
		t, err := scanAppPassword(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

func (r *appPasswordRepo) ListByUser(ctx context.Context, userID int64) ([]AppPassword, error) {
	const q = `SELECT id, user_id, label, token_hash, digest_md5_ha1, digest_sha256_ha1, created_at, expires_at, revoked_at, last_used_at FROM app_passwords WHERE user_id=$1 ORDER BY created_at DESC`
	defer observeDB(ctx, "app_passwords.list_by_user")()
	rows, err := r.pool.QueryContext(ctx, q, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []AppPassword
	for rows.Next() {
		t, err := scanAppPassword(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, t)
	}
	return result, rows.Err()
}

func (r *appPasswordRepo) GetByID(ctx context.Context, id int64) (*AppPassword, error) {
	const q = `SELECT id, user_id, label, token_hash, digest_md5_ha1, digest_sha256_ha1, created_at, expires_at, revoked_at, last_used_at FROM app_passwords WHERE id=$1`
	defer observeDB(ctx, "app_passwords.get_by_id")()
	row := r.pool.QueryRowContext(ctx, q, id)
	t, err := scanAppPassword(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &t, nil
}

func (r *appPasswordRepo) StillValid(ctx context.Context, id, userID int64, email, tokenHash string) (bool, error) {
	const q = `
SELECT EXISTS (
    SELECT 1
    FROM app_passwords t
    JOIN users u ON u.id = t.user_id
    WHERE t.id=$1 AND t.user_id=$2 AND u.primary_email=$3 AND t.token_hash=$4
      AND t.revoked_at IS NULL AND (t.expires_at IS NULL OR t.expires_at > NOW())
)`
	defer observeDB(ctx, "app_passwords.still_valid")()
	var valid bool
	if err := r.pool.QueryRowContext(ctx, q, id, userID, email, tokenHash).Scan(&valid); err != nil {
		return false, err
	}
	return valid, nil
}

func (r *appPasswordRepo) Revoke(ctx context.Context, id int64) error {
	const q = `UPDATE app_passwords SET revoked_at = NOW() WHERE id=$1`
	defer observeDB(ctx, "app_passwords.revoke")()
	_, err := r.pool.ExecContext(ctx, q, id)
	return err
}

func (r *appPasswordRepo) DeleteRevoked(ctx context.Context, id int64) error {
	const q = `DELETE FROM app_passwords WHERE id=$1 AND revoked_at IS NOT NULL`
	defer observeDB(ctx, "app_passwords.delete_revoked")()
	_, err := r.pool.ExecContext(ctx, q, id)
	return err
}

func (r *appPasswordRepo) PurgeDigestCredentials(ctx context.Context) (int64, error) {
	const q = `UPDATE app_passwords SET digest_md5_ha1=NULL, digest_sha256_ha1=NULL
        WHERE digest_md5_ha1 IS NOT NULL OR digest_sha256_ha1 IS NOT NULL`
	defer observeDB(ctx, "app_passwords.purge_digest_credentials")()
	result, err := r.pool.ExecContext(ctx, q)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

func (r *appPasswordRepo) TouchLastUsed(ctx context.Context, id int64) error {
	const q = `UPDATE app_passwords SET last_used_at = NOW() WHERE id=$1`
	defer observeDB(ctx, "app_passwords.touch_last_used")()
	_, err := r.pool.ExecContext(ctx, q, id)
	return err
}

// digestNonceRepo implements DigestNonceRepository.
type digestNonceRepo struct {
	pool dbPool
}

// Consume claims the pair by inserting it. The primary key decides the race, so
// two instances handed the same captured Authorization header cannot both see
// an insert: the loser changes no row and reads that as the replay it is.
func (r *digestNonceRepo) Consume(ctx context.Context, tokenID int64, nonce string, nonceCount uint32, expiresAt time.Time) (bool, error) {
	const q = `
INSERT INTO digest_nonce_counts (token_id, nonce, nonce_count, expires_at)
VALUES ($1, $2, $3, $4)
ON CONFLICT (token_id, nonce, nonce_count) DO NOTHING
`
	defer observeDB(ctx, "digest_nonce.consume")()
	res, err := r.pool.ExecContext(ctx, q, tokenID, nonce, int64(nonceCount), expiresAt)
	if err != nil {
		return false, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return rows == 1, nil
}

func (r *digestNonceRepo) DeleteExpired(ctx context.Context) (int64, error) {
	const q = `DELETE FROM digest_nonce_counts WHERE expires_at < NOW()`
	defer observeDB(ctx, "digest_nonce.delete_expired")()
	res, err := r.pool.ExecContext(ctx, q)
	if err != nil {
		return 0, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return rows, nil
}

// deletedResourceRepo implements DeletedResourceRepository.
type deletedResourceRepo struct {
	pool dbPool
}

func (r *deletedResourceRepo) DeleteByIdentity(ctx context.Context, resourceType string, collectionID int64, uid, resourceName string) error {
	const q = `DELETE FROM deleted_resources WHERE resource_type=$1 AND collection_id=$2 AND uid=$3 AND resource_name=$4`
	defer observeDB(ctx, "deleted_resources.delete_by_identity")()
	_, err := r.pool.ExecContext(ctx, q, resourceType, collectionID, uid, resourceName)
	return err
}

func (r *deletedResourceRepo) Cleanup(ctx context.Context, olderThan time.Duration) (int64, error) {
	const q = `DELETE FROM deleted_resources WHERE deleted_at < $1`
	defer observeDB(ctx, "deleted_resources.cleanup")()
	cutoff := time.Now().Add(-olderThan)
	res, err := r.pool.ExecContext(ctx, q, cutoff)
	if err != nil {
		return 0, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return rows, nil
}

// sessionRepo implements SessionRepository.
type sessionRepo struct {
	pool dbPool
}

func (r *sessionRepo) Create(ctx context.Context, session Session) (*Session, error) {
	const q = `
INSERT INTO sessions (id, user_id, user_agent, ip_address, expires_at)
VALUES ($1, $2, $3, $4, $5)
RETURNING id, user_id, user_agent, ip_address, created_at, expires_at, last_seen_at
`
	if err := inReadSnapshot(ctx); err != nil {
		return nil, err
	}
	defer observeDB(ctx, "sessions.create")()
	row := r.pool.QueryRowContext(ctx, q, session.ID, session.UserID, session.UserAgent, session.IPAddress, session.ExpiresAt)
	s, err := scanSession(row.Scan)
	if err != nil {
		return nil, err
	}
	return &s, nil
}

func (r *sessionRepo) GetByID(ctx context.Context, id string) (*Session, error) {
	const q = `SELECT id, user_id, user_agent, ip_address, created_at, expires_at, last_seen_at FROM sessions WHERE id=$1 AND expires_at > NOW()`
	defer observeDB(ctx, "sessions.get_by_id")()
	row := r.pool.QueryRowContext(ctx, q, id)
	s, err := scanSession(row.Scan)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return &s, nil
}

func (r *sessionRepo) ListByUser(ctx context.Context, userID int64) ([]Session, error) {
	const q = `SELECT id, user_id, user_agent, ip_address, created_at, expires_at, last_seen_at FROM sessions WHERE user_id=$1 AND expires_at > NOW() ORDER BY last_seen_at DESC`
	defer observeDB(ctx, "sessions.list_by_user")()
	rows, err := r.pool.QueryContext(ctx, q, userID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []Session
	for rows.Next() {
		s, err := scanSession(rows.Scan)
		if err != nil {
			return nil, err
		}
		result = append(result, s)
	}
	return result, rows.Err()
}

func (r *sessionRepo) TouchLastSeen(ctx context.Context, id string) error {
	const q = `UPDATE sessions SET last_seen_at = NOW() WHERE id=$1`
	defer observeDB(ctx, "sessions.touch_last_seen")()
	_, err := r.pool.ExecContext(ctx, q, id)
	return err
}

func (r *sessionRepo) Delete(ctx context.Context, id string) error {
	const q = `DELETE FROM sessions WHERE id=$1`
	defer observeDB(ctx, "sessions.delete")()
	_, err := r.pool.ExecContext(ctx, q, id)
	return err
}

func (r *sessionRepo) DeleteByUser(ctx context.Context, userID int64) error {
	const q = `DELETE FROM sessions WHERE user_id=$1`
	defer observeDB(ctx, "sessions.delete_by_user")()
	_, err := r.pool.ExecContext(ctx, q, userID)
	return err
}

func (r *sessionRepo) DeleteExpired(ctx context.Context) (int64, error) {
	const q = `DELETE FROM sessions WHERE expires_at < NOW()`
	defer observeDB(ctx, "sessions.delete_expired")()
	res, err := r.pool.ExecContext(ctx, q)
	if err != nil {
		return 0, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return rows, nil
}

// lockRepo implements LockRepository.
type lockRepo struct {
	pool dbPool
}

// Every resource a lock covers reports it in DAV:lockdiscovery, to everyone who
// can read the resource, so the number of locks is bounded: the active ones
// rooted at one resource, which only shared locks can make more than one, and
// the active ones one user holds.
const (
	maxLocksPerResource = 8
	maxLocksPerUser     = 1000
)

func validateLockDepth(depth string) error {
	switch strings.ToLower(strings.TrimSpace(depth)) {
	case "0", "infinity":
		return nil
	default:
		return errors.New("invalid lock depth")
	}
}

func (r *lockRepo) Create(ctx context.Context, lock Lock) (*Lock, error) {
	defer observeDB(ctx, "locks.create")()
	if err := validateLockDepth(lock.Depth); err != nil {
		return nil, err
	}
	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	created, err := createLockTx(ctx, tx, lock, nil)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return created, nil
}

// createLockTx records lock after checking, under the DAV path locks of its
// resource, that the target is still in the state the request was authorized
// against and that no existing lock conflicts with it. Locks are active by
// clock_timestamp(), not NOW(), which is when the transaction began, before
// it waited for the path locks: a conflicting lock that expired during the
// wait refuses nothing. A lock with no ExpiresAt expires TimeoutSeconds after
// it is recorded, however long the wait was.
func createLockTx(ctx context.Context, tx *sql.Tx, lock Lock, acl *ACLGuard) (*Lock, error) {
	// Serialize concurrent lock creation for the resource and its parent path so
	// parent/child lock requests observe each other before conflict checks run.
	if err := acquireDAVPathLocks(ctx, tx, lock.ResourcePath); err != nil {
		return nil, err
	}
	originalResourcePath := lock.ResourcePath
	if err := canonicalizePendingCollectionLockTx(ctx, tx, &lock); err != nil {
		return nil, err
	}
	if lock.ExpectedTargetExists != nil && !*lock.ExpectedTargetExists && lock.ResourcePath != originalResourcePath {
		return nil, ErrResourceStateChanged
	}
	if err := validateACLGuardTx(ctx, tx, acl); err != nil {
		return nil, err
	}
	if lock.ExpectedCollection != "" {
		if err := validateTargetStateTx(ctx, tx, lock.ExpectedCollection, lock.ExpectedCollectionID, lock.ExpectedResourceState); err != nil {
			return nil, err
		}
		if err := validateMemberAbsentTx(ctx, tx, lock.ExpectedCollection, lock.ExpectedCollectionID, lock.ExpectedAbsentMember); err != nil {
			return nil, err
		}
	}

	// Check for conflicting locks on the resource itself.
	const conflictQ = `SELECT lock_scope FROM locks WHERE resource_path = $1 AND expires_at > clock_timestamp()`
	rows, err := tx.QueryContext(ctx, conflictQ, lock.ResourcePath)
	if err != nil {
		return nil, err
	}
	sharing := 0
	for rows.Next() {
		var existingScope string
		if err := rows.Scan(&existingScope); err != nil {
			rows.Close()
			return nil, err
		}
		sharing++
		if existingScope == "exclusive" || lock.LockScope == "exclusive" {
			rows.Close()
			return nil, ErrLockConflict
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if sharing >= maxLocksPerResource {
		return nil, ErrLockLimit
	}

	// Check for depth-infinity ancestor locks that would conflict.
	ancestors := lockAncestorPaths(lock.ResourcePath)
	if len(ancestors) > 0 {
		const ancestorQ = `SELECT lock_scope FROM locks WHERE resource_path = ANY($1) AND depth = 'infinity' AND expires_at > clock_timestamp()`
		aRows, err := tx.QueryContext(ctx, ancestorQ, pq.Array(ancestors))
		if err != nil {
			return nil, err
		}
		for aRows.Next() {
			var existingScope string
			if err := aRows.Scan(&existingScope); err != nil {
				aRows.Close()
				return nil, err
			}
			if existingScope == "exclusive" || lock.LockScope == "exclusive" {
				aRows.Close()
				return nil, ErrLockConflict
			}
		}
		aRows.Close()
		if err := aRows.Err(); err != nil {
			return nil, err
		}
	}

	if lock.Depth == "infinity" {
		query, args := lockDescendantScopeQuery, []any{}
		low, high, bounded := lockPathPrefixRange(strings.TrimSuffix(lock.ResourcePath, "/") + "/")
		if bounded {
			args = append(args, low, high)
		} else {
			query, args = lockUnboundedDescendantScopeQuery, append(args, low)
		}
		dRows, err := tx.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, err
		}
		for dRows.Next() {
			var existingScope string
			if err := dRows.Scan(&existingScope); err != nil {
				dRows.Close()
				return nil, err
			}
			if existingScope == "exclusive" || lock.LockScope == "exclusive" {
				dRows.Close()
				return nil, ErrLockConflict
			}
		}
		dRows.Close()
		if err := dRows.Err(); err != nil {
			return nil, err
		}
	}

	// LOCKs of one user on different resources do not wait for each other, so
	// those running at once can each find room here: the bound can be passed
	// by the few that do.
	const heldQ = `SELECT count(*) FROM locks WHERE user_id = $1 AND expires_at > clock_timestamp()`
	var held int
	if err := tx.QueryRowContext(ctx, heldQ, lock.UserID).Scan(&held); err != nil {
		return nil, err
	}
	if held >= maxLocksPerUser {
		return nil, ErrLockLimit
	}

	const insertQ = `
INSERT INTO locks (token, resource_path, user_id, lock_scope, lock_type, depth, owner_info, timeout_seconds, expires_at)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, COALESCE($9::timestamptz, clock_timestamp() + $8::integer * interval '1 second'))
RETURNING ` + lockColumnsWithOwner
	var expiresAt *time.Time
	if !lock.ExpiresAt.IsZero() {
		expiresAt = &lock.ExpiresAt
	}
	l, err := scanLockWithOwner(tx.QueryRowContext(ctx, insertQ, lock.Token, lock.ResourcePath, lock.UserID, lock.LockScope, lock.LockType, lock.Depth, lock.OwnerInfo, lock.TimeoutSeconds, expiresAt).Scan)
	if err != nil {
		return nil, err
	}
	return &l, nil
}

// validateMemberAbsentTx fails with ErrResourceStateChanged once the
// collection kind and collectionID name has a member called name: the
// Request-URI the lock was decided for names that member from then on, not
// the lock's resource. Writers of a member hold its collection's path lock
// exclusively, as the lock's own path locks hold it (a target's parent is
// taken exclusively), so a member created concurrently is either seen here
// or created after the lock.
func validateMemberAbsentTx(ctx context.Context, tx *sql.Tx, kind string, collectionID int64, name string) error {
	if name == "" {
		return nil
	}
	var query string
	switch kind {
	case CollectionKindCalendar:
		query = `SELECT EXISTS (SELECT 1 FROM events WHERE calendar_id=$1 AND resource_name=$2)`
	case CollectionKindAddressBook:
		query = `SELECT EXISTS (SELECT 1 FROM contacts WHERE address_book_id=$1 AND resource_name=$2)`
	default:
		return nil
	}
	var exists bool
	if err := tx.QueryRowContext(ctx, query, collectionID, name).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return ErrResourceStateChanged
	}
	return nil
}

// pendingLockCollection is a collection kind whose pending lock paths,
// <pendingPrefix><user>/<segment>, hold the locks taken on a Request-URI that
// named one of the user's collections before it existed. idQuery finds the
// user's collections the segment names now, as the DAV layer resolves it.
type pendingLockCollection struct {
	pendingPrefix, canonicalPrefix, idQuery string
}

var pendingLockCollections = []pendingLockCollection{
	{
		pendingPrefix: "/dav/calendars/.pending/", canonicalPrefix: "/dav/calendars",
		idQuery: `SELECT id FROM calendars WHERE user_id=$1 AND LOWER(slug)=LOWER($2) ORDER BY id LIMIT 2`,
	},
	{
		pendingPrefix: "/dav/addressbooks/.pending/", canonicalPrefix: "/dav/addressbooks",
		idQuery: `SELECT id FROM address_books WHERE user_id=$1 AND name=$2 ORDER BY id LIMIT 2`,
	},
}

// canonicalizePendingCollectionLockTx moves lock, when it is on a pending path
// of its owner's, to the canonical path of the collection the path's segment
// names now. The caller holds the pending path, which the MKCOL or MKCALENDAR
// creating that collection holds too while it moves the pending locks, so a
// collection created while the lock waited is found here. A segment naming
// more than one collection names no single one the lock could be on, and the
// lock fails with ErrResourceStateChanged.
func canonicalizePendingCollectionLockTx(ctx context.Context, tx *sql.Tx, lock *Lock) error {
	if lock == nil {
		return nil
	}
	for _, collection := range pendingLockCollections {
		userID, segment, ok := pendingCollectionLockIdentity(collection.pendingPrefix, lock.ResourcePath)
		if !ok {
			continue
		}
		if userID != lock.UserID {
			return nil
		}
		rows, err := tx.QueryContext(ctx, collection.idQuery, userID, segment)
		if err != nil {
			return err
		}
		var ids []int64
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return err
			}
			ids = append(ids, id)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		switch len(ids) {
		case 0:
			return nil
		case 1:
			lock.ResourcePath = path.Join(collection.canonicalPrefix, strconv.FormatInt(ids[0], 10))
			return nil
		default:
			return ErrResourceStateChanged
		}
	}
	return nil
}

func pendingCollectionLockIdentity(prefix, resourcePath string) (int64, string, bool) {
	cleanPath := path.Clean(resourcePath)
	if !strings.HasPrefix(cleanPath, prefix) {
		return 0, "", false
	}
	parts := strings.Split(strings.TrimPrefix(cleanPath, prefix), "/")
	if len(parts) != 2 || parts[1] == "" {
		return 0, "", false
	}
	userID, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || userID <= 0 {
		return 0, "", false
	}
	return userID, parts[1], true
}

// davPathLock is one advisory lock a transaction takes on a DAV resource path.
// key is what PostgreSQL actually locks; path is kept for diagnostics.
type davPathLock struct {
	key       int64
	path      string
	exclusive bool
}

// davPathLockQuery takes a whole davPathLocks set in one round trip. unnest
// scans the arrays in the order they were built and the lock call in the target
// list runs as each row is produced, so the set is still acquired in the key
// order that keeps overlapping callers deadlock-free. Splitting the two modes
// into separate statements would acquire them in two disjoint orders instead,
// and an ORDER BY here would not help: the planner is free to evaluate the
// target list below the sort.
const davPathLockQuery = `
SELECT CASE WHEN l.exclusive THEN pg_advisory_xact_lock(l.key)
            ELSE pg_advisory_xact_lock_shared(l.key) END
FROM unnest($1::bigint[], $2::boolean[]) AS l(key, exclusive)`

// davPathLockKey maps a DAV path to its advisory lock key. It uses the whole
// 64-bit key space so that two paths sharing a key, which would silently merge
// their locks, stays practically impossible.
func davPathLockKey(resourcePath string) int64 {
	hash := fnv.New64a()
	hash.Write([]byte(resourcePath))
	return int64(hash.Sum64())
}

// davPathLocks orders the advisory locks a transaction must hold to serialize
// DAV writes to resourcePaths against the operations that can conflict with
// them under RFC 4918.
//
// Each requested path is the caller's own target and is taken exclusively, and
// so is the collection directly containing a target. A member write changes its
// collection's CTag and sync token, and sync-collection reports the changes
// since a token as the rows stamped later than it. Those stamps are taken
// before the write commits, so they only order the way the commits do while
// writers to one collection exclude each other; two sibling writes left to run
// together could commit a stamp older than a token already handed out, and
// that change would never be reported.
//
// Every farther ancestor is only observed and is taken shared, so writes to
// different collections do not wait on each other, while a depth-infinity
// operation, which names the collection itself as a target, still excludes its
// members. The DAV root and the per-kind roots ("/dav", "/dav/calendars") are
// never taken exclusively on a child's behalf: every collection sits directly
// beneath one, and doing so would serialize the whole server.
//
// A path that is both exclusive and shared within the set is taken once,
// exclusively: taking it shared first and upgrading later would let two
// transactions that both hold it shared deadlock on the upgrade. The set is
// sorted by lock key, the value PostgreSQL actually orders waiters on, so every
// transaction walks one total order and overlapping sets cannot deadlock
// against each other. Paths that share a key merge into one entry for the same
// reason.
func davPathLocks(resourcePaths ...string) []davPathLock {
	return davPathLockSet(resourcePaths, nil)
}

// davPathLockSet is davPathLocks for the exclusive targets together with the
// shared ones: paths a transaction only relies on, held shared with every
// ancestor so no lock covering them can be removed until it ends (UNLOCK takes
// the lock's own path exclusively), without excluding anything that merely
// reads or writes beside them.
func davPathLockSet(exclusiveTargets, sharedTargets []string) []davPathLock {
	byKey := make(map[int64]davPathLock, (len(exclusiveTargets)+len(sharedTargets))*3)
	add := func(lockPath string, exclusive bool) {
		key := davPathLockKey(lockPath)
		current, seen := byKey[key]
		if seen && (current.exclusive || !exclusive) {
			return
		}
		if seen {
			lockPath = current.path
		}
		byKey[key] = davPathLock{key: key, path: lockPath, exclusive: exclusive}
	}
	for _, resourcePath := range exclusiveTargets {
		target := path.Clean(resourcePath)
		add(target, true)
		for i, ancestor := range lockAncestorPaths(target) {
			add(ancestor, i == 0 && !isDAVRootPath(ancestor))
		}
	}
	for _, resourcePath := range sharedTargets {
		target := path.Clean(resourcePath)
		add(target, false)
		for _, ancestor := range lockAncestorPaths(target) {
			add(ancestor, false)
		}
	}

	locks := make([]davPathLock, 0, len(byKey))
	for _, lock := range byKey {
		locks = append(locks, lock)
	}
	slices.SortFunc(locks, func(a, b davPathLock) int { return cmp.Compare(a.key, b.key) })
	return locks
}

// isDAVRootPath reports whether p is "/dav" or one of the per-kind roots
// directly beneath it, none of which is a collection a member write changes.
func isDAVRootPath(p string) bool {
	return strings.Count(p, "/") <= 2
}

// acquireDAVPathLocks takes the advisory locks davPathLocks assigns to
// resourcePaths. Callers that need more than one lock set in a single
// transaction must pass every target to one call: two calls decide the
// exclusive set independently and can order or upgrade them against each other.
func acquireDAVPathLocks(ctx context.Context, tx execContext, resourcePaths ...string) error {
	return acquireDAVPathLockSet(ctx, tx, resourcePaths, nil)
}

// acquireDAVPathLockSet takes the advisory locks davPathLockSet assigns, under
// the rule acquireDAVPathLocks states.
func acquireDAVPathLockSet(ctx context.Context, tx execContext, exclusive, shared []string) error {
	return acquireDAVPathLockList(ctx, tx, davPathLockSet(exclusive, shared))
}

// acquireDAVPathLockList takes locks, ordered by key as davPathLockSet orders
// them, in one round trip.
func acquireDAVPathLockList(ctx context.Context, tx execContext, locks []davPathLock) error {
	if len(locks) == 0 {
		return nil
	}
	keys, modes := davPathLockArrays(locks)
	_, err := tx.ExecContext(ctx, davPathLockQuery, pq.Array(keys), pq.Array(modes))
	return lockDeadlockAsStateChange(err)
}

// lockDeadlockAsStateChange is err, and ErrResourceStateChanged as well when
// PostgreSQL broke a deadlock by failing the lock it waited for: the
// transaction is to be run again against the state as it then stands, as the
// write paths do for a state that changed under them, rather than answered as
// a server failure.
func lockDeadlockAsStateChange(err error) error {
	var pqErr *pq.Error
	if errors.As(err, &pqErr) && pqErr.Code == "40P01" {
		return fmt.Errorf("%w: %w", ErrResourceStateChanged, err)
	}
	return err
}

// davPathLockArrays are the parameters davPathLockQuery takes locks from.
func davPathLockArrays(locks []davPathLock) (keys []int64, exclusive []bool) {
	keys = make([]int64, len(locks))
	exclusive = make([]bool, len(locks))
	for i, lock := range locks {
		keys[i] = lock.key
		exclusive[i] = lock.exclusive
	}
	return keys, exclusive
}

// davPathAndIdentityLockQuery is davPathLockQuery followed, in the same round
// trip, by the identity locks davObjectIdentityLockQuery takes. Append runs its
// branches one after the other, so every path lock is held before the first
// identity lock is requested: the order every member write takes them in.
const davPathAndIdentityLockQuery = davPathLockQuery + `
UNION ALL
SELECT pg_advisory_xact_lock(hashtext(k)) FROM unnest($3::text[]) AS k`

// acquireDAVPathAndIdentityLocks takes locks as acquireDAVPathLockList does
// and then the identity locks davObjectIdentityLockKeys built, in one round
// trip.
func acquireDAVPathAndIdentityLocks(ctx context.Context, tx execContext, locks []davPathLock, identityKeys []string) error {
	if len(identityKeys) == 0 {
		return acquireDAVPathLockList(ctx, tx, locks)
	}
	keys, modes := davPathLockArrays(locks)
	_, err := tx.ExecContext(ctx, davPathAndIdentityLockQuery, pq.Array(keys), pq.Array(modes), pq.Array(identityKeys))
	return lockDeadlockAsStateChange(err)
}

// lockAncestorPaths returns all parent paths of p, excluding p itself.
func lockAncestorPaths(p string) []string {
	p = strings.TrimSuffix(p, "/")
	var ancestors []string
	for {
		idx := strings.LastIndex(p, "/")
		if idx <= 0 {
			break
		}
		parent := p[:idx]
		if parent == "" {
			break
		}
		ancestors = append(ancestors, parent)
		p = parent
	}
	return ancestors
}

// lockColumns are a lock's columns but owner_info, which nothing but
// DAV:lockdiscovery and the answer to a LOCK reads.
const (
	lockColumns          = `id, token, resource_path, user_id, lock_scope, lock_type, depth, timeout_seconds, created_at, expires_at`
	lockColumnsWithOwner = lockColumns + `, owner_info`
)

// scanLock scans the lockColumns of a row.
func scanLock(scan rowScanner) (Lock, error) {
	var l Lock
	err := scan(&l.ID, &l.Token, &l.ResourcePath, &l.UserID, &l.LockScope, &l.LockType, &l.Depth, &l.TimeoutSeconds, &l.CreatedAt, &l.ExpiresAt)
	return l, err
}

// scanLockWithOwner scans the lockColumnsWithOwner of a row.
func scanLockWithOwner(scan rowScanner) (Lock, error) {
	var l Lock
	err := scan(&l.ID, &l.Token, &l.ResourcePath, &l.UserID, &l.LockScope, &l.LockType, &l.Depth, &l.TimeoutSeconds, &l.CreatedAt, &l.ExpiresAt, &l.OwnerInfo)
	return l, err
}

func (r *lockRepo) GetByToken(ctx context.Context, token string) (*Lock, error) {
	const q = `SELECT ` + lockColumns + ` FROM locks WHERE token=$1 AND expires_at > NOW()`
	defer observeDB(ctx, "locks.get_by_token")()
	l, err := scanLock(r.pool.QueryRowContext(ctx, q, token).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &l, nil
}

func (r *lockRepo) ListByResource(ctx context.Context, resourcePath string) ([]Lock, error) {
	const q = `SELECT ` + lockColumns + ` FROM locks WHERE resource_path=$1 AND expires_at > NOW() ORDER BY created_at`
	defer observeDB(ctx, "locks.list_by_resource")()
	return queryMembers(ctx, r.pool, q, scanLock, resourcePath)
}

func (r *lockRepo) ListByResources(ctx context.Context, paths []string) ([]Lock, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	const q = `SELECT ` + lockColumns + ` FROM locks WHERE resource_path = ANY($1) AND expires_at > NOW() ORDER BY created_at, id`
	defer observeDB(ctx, "locks.list_by_resources")()
	return queryMembers(ctx, r.pool, q, scanLock, pq.Array(paths))
}

func (r *lockRepo) ListByResourcesWithOwners(ctx context.Context, paths []string) ([]Lock, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	const q = `SELECT ` + lockColumnsWithOwner + ` FROM locks WHERE resource_path = ANY($1) AND expires_at > NOW() ORDER BY created_at, id`
	defer observeDB(ctx, "locks.list_by_resources_with_owners")()
	return queryMembers(ctx, r.pool, q, scanLockWithOwner, pq.Array(paths))
}

// The active locks at paths starting with a prefix, read as the byte range
// lockPathPrefixRange gives, which idx_locks_resource_path_pattern serves under
// a generic plan as well as a custom one; starts_with keeps the range exact.
const (
	lockPrefixQuery                   = `SELECT ` + lockColumns + ` FROM locks WHERE resource_path ~>=~ $1 AND resource_path ~<~ $2 AND starts_with(resource_path, $1) AND expires_at > NOW() ORDER BY created_at`
	lockPrefixesQuery                 = `SELECT ` + lockColumns + ` FROM unnest($1::text[], $2::text[]) AS prefix(low, high) JOIN locks ON resource_path ~>=~ prefix.low AND resource_path ~<~ prefix.high AND starts_with(resource_path, prefix.low) WHERE expires_at > NOW() ORDER BY created_at, id`
	lockDescendantScopeQuery          = `SELECT lock_scope FROM locks WHERE resource_path ~>=~ $1 AND resource_path ~<~ $2 AND starts_with(resource_path, $1) AND expires_at > clock_timestamp()`
	lockUnboundedPrefixQuery          = `SELECT ` + lockColumns + ` FROM locks WHERE starts_with(resource_path, $1) AND expires_at > NOW() ORDER BY created_at`
	lockUnboundedDescendantScopeQuery = `SELECT lock_scope FROM locks WHERE starts_with(resource_path, $1) AND expires_at > clock_timestamp()`
)

// lockPathPrefixRange returns the byte range [low, high) holding exactly the
// paths that start with prefix, as text_pattern_ops orders them: low is the
// prefix, and high is it cut after its last ASCII octet below DEL, that octet
// raised by one, which keeps high valid UTF-8 and above every path starting
// with prefix. A prefix with no such octet has no bound.
func lockPathPrefixRange(prefix string) (low, high string, bounded bool) {
	for i := len(prefix) - 1; i >= 0; i-- {
		if prefix[i] < 0x7f {
			return prefix, prefix[:i] + string(rune(prefix[i]+1)), true
		}
	}
	return prefix, "", false
}

func (r *lockRepo) ListByResourcePrefix(ctx context.Context, prefix string) ([]Lock, error) {
	defer observeDB(ctx, "locks.list_by_resource_prefix")()
	low, high, bounded := lockPathPrefixRange(prefix)
	query, args := lockPrefixQuery, []any{low, high}
	if !bounded {
		query, args = lockUnboundedPrefixQuery, []any{prefix}
	}
	return queryMembers(ctx, r.pool, query, scanLock, args...)
}

func (r *lockRepo) ListByResourcePrefixes(ctx context.Context, prefixes []string) ([]Lock, error) {
	defer observeDB(ctx, "locks.list_by_resource_prefixes")()
	lows, highs := make([]string, 0, len(prefixes)), make([]string, 0, len(prefixes))
	for _, prefix := range prefixes {
		low, high, bounded := lockPathPrefixRange(prefix)
		if !bounded {
			return nil, fmt.Errorf("lock path prefix %q has no upper bound", prefix)
		}
		lows, highs = append(lows, low), append(highs, high)
	}
	if len(lows) == 0 {
		return nil, nil
	}
	return queryMembers(ctx, r.pool, lockPrefixesQuery, scanLock, pq.Array(lows), pq.Array(highs))
}

func (r *lockRepo) MoveResourcePath(ctx context.Context, fromPath, toPath string) error {
	if fromPath == toPath {
		return nil
	}
	defer observeDB(ctx, "locks.move_resource_path")()

	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const deleteQ = `DELETE FROM locks WHERE resource_path=$1 AND expires_at > clock_timestamp()`
	if _, err := tx.ExecContext(ctx, deleteQ, toPath); err != nil {
		return err
	}

	const moveQ = `UPDATE locks SET resource_path=$1 WHERE resource_path=$2 AND expires_at > clock_timestamp()`
	if _, err := tx.ExecContext(ctx, moveQ, toPath, fromPath); err != nil {
		return err
	}

	return tx.Commit()
}

func (r *lockRepo) DeleteByResourcePath(ctx context.Context, resourcePath string) error {
	const q = `DELETE FROM locks WHERE resource_path=$1`
	defer observeDB(ctx, "locks.delete_by_resource_path")()
	_, err := r.pool.ExecContext(ctx, q, resourcePath)
	return err
}

// Delete removes the lock token names under the DAV path locks of the
// resource it is on, taken as creating it took them. A write that checked the
// lock in its own transaction holds one of them until it commits, its target
// or an ancestor of it, so UNLOCK never reports a lock removed that such a
// write then commits under. A lock already gone counts as deleted.
func (r *lockRepo) Delete(ctx context.Context, token string) error {
	defer observeDB(ctx, "locks.delete")()
	if err := deleteLock(ctx, r.pool, token, "", nil); !errors.Is(err, ErrNotFound) {
		return err
	}
	return nil
}

// txBeginner begins the transactions deleteLock runs in: a Store, which
// observes them, or a repository's pool.
type txBeginner interface {
	BeginTx(ctx context.Context, opts *sql.TxOptions) (*sql.Tx, error)
}

// deleteLock deletes the lock token names, once lockPreconditions hold, under
// the path locks of the resource it is on, read again when it has moved to
// another resource meanwhile. It fails with ErrNotFound when no lock has the
// token. An UNLOCK names root, the resource it authorized the removal
// against: it removes only an active lock, failing with ErrNotFound for one
// that expired, and only while the lock is rooted there, failing with
// ErrResourceStateChanged once it has moved. The repository's Delete names no
// root and removes the lock wherever it is, expired or not.
func deleteLock(ctx context.Context, pool txBeginner, token, root string, lockPreconditions []LockPrecondition) error {
	for {
		deleted, err := deleteLockUnderPathLocks(ctx, pool, token, root, lockPreconditions)
		if err != nil || deleted {
			return err
		}
	}
}

// deleteLockUnderPathLocks makes one deleteLock attempt, reporting false when
// the lock moved to another resource, was removed or, for an UNLOCK, expired
// after its path was read. Activity is read from clock_timestamp(): NOW() is
// when the transaction began, before it waited for the path locks.
func deleteLockUnderPathLocks(ctx context.Context, pool txBeginner, token, root string, lockPreconditions []LockPrecondition) (bool, error) {
	tx, err := pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	lockQuery := `SELECT resource_path FROM locks WHERE token=$1`
	deletion := `DELETE FROM locks WHERE token=$1 AND resource_path=$2`
	if root != "" {
		lockQuery += ` AND expires_at > clock_timestamp()`
		deletion += ` AND expires_at > clock_timestamp()`
	}
	var resourcePath string
	err = tx.QueryRowContext(ctx, lockQuery, token).Scan(&resourcePath)
	if errors.Is(err, sql.ErrNoRows) {
		return false, ErrNotFound
	}
	if err != nil {
		return false, err
	}
	if root != "" && resourcePath != root {
		return false, ErrResourceStateChanged
	}
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, resourcePath); err != nil {
		return false, err
	}
	result, err := tx.ExecContext(ctx, deletion, token, resourcePath)
	if err != nil {
		return false, err
	}
	if rows, err := result.RowsAffected(); err != nil || rows == 0 {
		return false, err
	}
	return true, tx.Commit()
}

func (r *lockRepo) DeleteExpired(ctx context.Context) (int64, error) {
	const q = `DELETE FROM locks WHERE expires_at < NOW()`
	defer observeDB(ctx, "locks.delete_expired")()
	res, err := r.pool.ExecContext(ctx, q)
	if err != nil {
		return 0, err
	}
	rows, err := res.RowsAffected()
	if err != nil {
		return 0, err
	}
	return rows, nil
}

// Refresh gives the active lock token names newTimeout and newExpiry or, when
// newExpiry is zero, an expiry newTimeout seconds from PostgreSQL's clock as
// it refreshes the lock.
func (r *lockRepo) Refresh(ctx context.Context, token string, newTimeout int, newExpiry time.Time) (*Lock, error) {
	if err := inReadSnapshot(ctx); err != nil {
		return nil, err
	}
	defer observeDB(ctx, "locks.refresh")()
	var expiry *time.Time
	if !newExpiry.IsZero() {
		expiry = &newExpiry
	}
	return refreshLock(ctx, r.pool, token, "", newTimeout, expiry, nil)
}

// refreshLock gives the active lock token names newTimeout and newExpiry or,
// when that is nil, an expiry newTimeout seconds from the moment it is
// refreshed, once lockPreconditions hold, under the path locks of the
// resource it is on, read again when it has moved to another resource
// meanwhile. It fails with ErrNotFound when no active lock has the token. A
// LOCK refresh names root, the resource it authorized the refresh against,
// and fails with ErrResourceStateChanged once the lock has moved from there;
// the repository's Refresh names no root and follows the lock.
func refreshLock(ctx context.Context, pool txBeginner, token, root string, newTimeout int, newExpiry *time.Time, lockPreconditions []LockPrecondition) (*Lock, error) {
	for {
		refreshed, err := refreshLockUnderPathLocks(ctx, pool, token, root, newTimeout, newExpiry, lockPreconditions)
		if err != nil || refreshed != nil {
			return refreshed, err
		}
	}
}

// refreshLockUnderPathLocks makes one refreshLock attempt, returning no lock
// and no error when the lock moved or expired after its path was read.
// Activity and the new expiry are read from clock_timestamp(): NOW() is when
// the transaction began, before it waited for the path locks, and would
// revive a lock that expired during the wait.
func refreshLockUnderPathLocks(ctx context.Context, pool txBeginner, token, root string, newTimeout int, newExpiry *time.Time, lockPreconditions []LockPrecondition) (*Lock, error) {
	tx, err := pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var resourcePath string
	err = tx.QueryRowContext(ctx, `SELECT resource_path FROM locks WHERE token=$1 AND expires_at > clock_timestamp()`, token).Scan(&resourcePath)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	if root != "" && resourcePath != root {
		return nil, ErrResourceStateChanged
	}
	if err := validateLockPreconditionsTx(ctx, tx, lockPreconditions, resourcePath); err != nil {
		return nil, err
	}
	const q = `UPDATE locks SET timeout_seconds=$1, expires_at=COALESCE($2::timestamptz, clock_timestamp() + $1::integer * interval '1 second') WHERE token=$3 AND resource_path=$4 AND expires_at > clock_timestamp() RETURNING ` + lockColumnsWithOwner
	l, err := scanLockWithOwner(tx.QueryRowContext(ctx, q, newTimeout, newExpiry, token, resourcePath).Scan)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &l, nil
}

// aclRepo implements ACLRepository.
type aclRepo struct {
	pool dbPool
}

func (r *aclRepo) SetACL(ctx context.Context, resourcePath string, entries []ACLEntry) error {
	defer observeDB(ctx, "acl.set_acl")()
	return runNamingLockedTx(ctx, r.pool.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		if err := lockACLPathsTx(ctx, tx, resourcePath); err != nil {
			return err
		}
		return setACLTx(ctx, tx, resourcePath, entries)
	})
}

// runNamingLockedTx runs body in a transaction begin starts with opts,
// committed when body succeeds, as one attempt of retryRenamedCollection:
// body takes collections' naming locks and fails with errCollectionRenamed
// when it finds one renamed before they were held.
func runNamingLockedTx(ctx context.Context, begin func(context.Context, *sql.TxOptions) (*sql.Tx, error), opts *sql.TxOptions, body func(*sql.Tx) error) error {
	return retryRenamedCollection(func() error {
		tx, err := begin(ctx, opts)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := body(tx); err != nil {
			return err
		}
		return tx.Commit()
	})
}

// UpdateACL derives the resource's new ACL from its current one without the
// read and the write being able to interleave with another writer's.
func (r *aclRepo) UpdateACL(ctx context.Context, resourcePath string, mutate func([]ACLEntry) ([]ACLEntry, error)) error {
	defer observeDB(ctx, "acl.update_acl")()
	return runNamingLockedTx(ctx, r.pool.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		// Locking before the snapshot read is the whole point: mutate derives
		// the new ACL from that read, so a hold that only starts at the write
		// lets a caller write back a stale ACL.
		if err := lockACLPathsTx(ctx, tx, resourcePath); err != nil {
			return err
		}
		return updateACLTx(ctx, tx, resourcePath, mutate)
	})
}

// updateACLTx replaces the ACL at resourcePath with mutate's result. The caller
// holds the DAV path lock for the path before the call.
func updateACLTx(ctx context.Context, tx *sql.Tx, resourcePath string, mutate func([]ACLEntry) ([]ACLEntry, error)) error {
	const q = `SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE resource_path = $1 ORDER BY ace_order, id`
	rows, err := tx.QueryContext(ctx, q, resourcePath)
	if err != nil {
		return err
	}
	current, err := scanACLEntries(rows)
	rows.Close()
	if err != nil {
		return err
	}

	next, err := mutate(current)
	if err != nil {
		return err
	}
	return setACLTx(ctx, tx, resourcePath, next)
}

// RevokePrincipalGrants revokes a share across the whole collection. Member
// grants are evaluated before the collection's, so one left behind would keep
// that resource readable after a collection-only revocation. They carry no
// origin, so every member grant the principal holds goes, including any the
// owner set on a resource directly.
func (r *aclRepo) RevokePrincipalGrants(ctx context.Context, collectionPath, principalHref string, collectionPrivileges []string) error {
	defer observeDB(ctx, "acl.revoke_principal_grants")()
	return runNamingLockedTx(ctx, r.pool.BeginTx, pathLockedTxOptions(), func(tx *sql.Tx) error {
		// Holding the collection exclusively excludes every ACL write and
		// member write beneath it too: each of those holds its collection
		// exclusively.
		if err := lockACLPathsTx(ctx, tx, collectionPath); err != nil {
			return err
		}
		return revokePrincipalGrantsTx(ctx, tx, collectionPath, principalHref, collectionPrivileges)
	})
}

// revokePrincipalGrantsTx is RevokePrincipalGrants within a transaction that
// holds collectionPath. A principal the revocation leaves without access has no
// use for a lock on the collection or beneath it, which would only keep the
// owner from writing, so the principal's locks there are deleted with the
// grants.
func revokePrincipalGrantsTx(ctx context.Context, tx *sql.Tx, collectionPath, principalHref string, collectionPrivileges []string) error {
	memberPattern := likeEscape(collectionPath) + "/%"
	principals := pq.Array(principalHrefSpellings(principalHref))
	privileges := pq.Array(collectionPrivileges)

	const scope = `is_grant AND principal_href = ANY($1) AND ((resource_path=$2 AND privilege = ANY($4)) OR resource_path LIKE $3 ESCAPE '\')`
	const listQ = `SELECT DISTINCT resource_path FROM acl_entries WHERE ` + scope + ` ORDER BY resource_path`
	rows, err := tx.QueryContext(ctx, listQ, principals, collectionPath, memberPattern, privileges)
	if err != nil {
		return err
	}
	var affected []string
	for rows.Next() {
		var resourcePath string
		if err := rows.Scan(&resourcePath); err != nil {
			rows.Close()
			return err
		}
		affected = append(affected, resourcePath)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if len(affected) > 0 {
		const deleteQ = `DELETE FROM acl_entries WHERE ` + scope
		if _, err := tx.ExecContext(ctx, deleteQ, principals, collectionPath, memberPattern, privileges); err != nil {
			return err
		}
		if err := touchACLDependentStates(ctx, tx, affected); err != nil {
			return err
		}
	}
	return deleteLocksOfExcludedPrincipalTx(ctx, tx, collectionPath, principalHref)
}

// deleteLocksOfExcludedPrincipalTx deletes the locks the user principalHref
// names holds on the collection and beneath it, unless the user still has
// access to it: as its owner, through an entry on the collection that grants
// any privilege to them or to DAV:all or DAV:authenticated, decided as the
// accessible-calendar queries decide it, or through a grant on something
// beneath it. The caller holds the collection's DAV path lock.
func deleteLocksOfExcludedPrincipalTx(ctx context.Context, tx *sql.Tx, collectionPath, principalHref string) error {
	userID, ok := principalUserID(principalHref)
	table, collectionID, isCollection := collectionOfPath(collectionPath)
	if !ok || !isCollection || strings.Count(collectionPath, "/") != 3 {
		return nil
	}
	predicate := "a.resource_path = $2"
	collectionAccess := strings.Join([]string{
		aclOrderedBooleanExpr(predicate, "$1", "read", "all"),
		aclOrderedBooleanExpr(predicate, "$1", "read-free-busy", "read", "all"),
		aclOrderedBooleanExpr(predicate, "$1", "write", "all"),
		aclOrderedBooleanExpr(predicate, "$1", "write-content", "write", "all"),
		aclOrderedBooleanExpr(predicate, "$1", "write-properties", "write", "all"),
		aclOrderedBooleanExpr(predicate, "$1", "bind", "write", "all"),
		aclOrderedBooleanExpr(predicate, "$1", "unbind", "write", "all"),
	}, ` OR `)
	query := `DELETE FROM locks WHERE user_id=$1 AND (resource_path=$2 OR resource_path LIKE $3 ESCAPE '\')
AND NOT EXISTS (SELECT 1 FROM ` + table + ` c WHERE c.id=$4 AND c.user_id=$1)
AND NOT (` + collectionAccess + `)
AND NOT EXISTS (SELECT 1 FROM acl_entries g WHERE g.is_grant AND g.resource_path LIKE $3 ESCAPE '\' AND g.principal_href IN ` + aclPrincipalListExpr("$1") + `)`
	_, err := tx.ExecContext(ctx, query, userID, collectionPath, likeEscape(collectionPath)+"/%", collectionID)
	return err
}

// principalUserID is the user a /dav/principals/{id} href, with or without its
// trailing slash, names.
func principalUserID(principalHref string) (int64, bool) {
	rest, ok := strings.CutPrefix(strings.TrimSuffix(principalHref, "/"), "/dav/principals/")
	if !ok {
		return 0, false
	}
	id, err := strconv.ParseInt(rest, 10, 64)
	return id, err == nil && id > 0
}

// principalHrefSpellings returns the stored forms of a principal href that the
// ACL evaluator folds together, so a SQL predicate matches the same rows the
// in-memory comparison does. Only the trailing slash varies in practice: every
// writer canonicalizes the rest before storing it.
func principalHrefSpellings(principalHref string) []string {
	trimmed := strings.TrimSuffix(principalHref, "/")
	if trimmed == "" {
		return []string{principalHref}
	}
	if trimmed == principalHref {
		return []string{principalHref, principalHref + "/"}
	}
	return []string{principalHref, trimmed}
}

// lockACLPathsTx serializes an ACL transaction against the DAV path space. The
// paths are targets, and so is the collection directly containing a member:
// changing a member's ACL bumps that collection's CTag and sync token, and a
// write guarded against the member's ACL holds the collection as well. It
// holds a calendar's naming locks too (aclNamingPathsTx).
func lockACLPathsTx(ctx context.Context, tx *sql.Tx, resourcePaths ...string) error {
	var naming []string
	for _, resourcePath := range resourcePaths {
		paths, err := aclNamingPathsTx(ctx, tx, resourcePath)
		if err != nil {
			return err
		}
		naming = append(naming, paths...)
	}
	if err := acquireDAVPathLocks(ctx, tx, append(slices.Clone(resourcePaths), naming...)...); err != nil {
		return err
	}
	return checkACLNamingTx(ctx, tx, naming, resourcePaths...)
}

// setACLTx replaces the ACL stored at resourcePath. The caller holds the DAV
// path lock for that path already: it is part of the transaction's exclusive
// set, which one ordered pass has to settle, and anything the caller read to
// derive these entries needs the hold to have started before the read.
func setACLTx(ctx context.Context, tx *sql.Tx, resourcePath string, entries []ACLEntry) error {
	type aclIdentity struct {
		principalHref string
		isGrant       bool
		privilege     string
	}

	const existingQ = `SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE resource_path = $1 ORDER BY ace_order, id`
	rows, err := tx.QueryContext(ctx, existingQ, resourcePath)
	if err != nil {
		return err
	}
	defer rows.Close()

	existingCreatedAt := make(map[aclIdentity]time.Time)
	for rows.Next() {
		var (
			id            int64
			existingPath  string
			principalHref string
			isGrant       bool
			privilege     string
			position      int
			createdAt     time.Time
		)
		if err := rows.Scan(&id, &existingPath, &principalHref, &isGrant, &privilege, &position, &createdAt); err != nil {
			return err
		}
		existingCreatedAt[aclIdentity{
			principalHref: principalHref,
			isGrant:       isGrant,
			privilege:     privilege,
		}] = createdAt
	}
	if err := rows.Err(); err != nil {
		return err
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM acl_entries WHERE resource_path = $1`, resourcePath); err != nil {
		return err
	}

	principals := make([]string, len(entries))
	grants := make([]bool, len(entries))
	privileges := make([]string, len(entries))
	positions := make([]int64, len(entries))
	createdAts := make([]string, len(entries))
	for i, entry := range entries {
		createdAt := entry.CreatedAt
		if createdAt.IsZero() {
			if preserved, ok := existingCreatedAt[aclIdentity{
				principalHref: entry.PrincipalHref,
				isGrant:       entry.IsGrant,
				privilege:     entry.Privilege,
			}]; ok {
				createdAt = preserved
			} else {
				createdAt = time.Now().UTC()
			}
		}
		principals[i], grants[i], privileges[i] = entry.PrincipalHref, entry.IsGrant, entry.Privilege
		positions[i], createdAts[i] = int64(entry.Position), createdAt.Format(time.RFC3339Nano)
	}
	if len(entries) > 0 {
		// Entries of one position are read back in id order, so the ids are
		// assigned in the order the entries were given.
		const insertQ = `
INSERT INTO acl_entries (resource_path, principal_href, is_grant, privilege, ace_order, created_at)
SELECT $1, entry.principal_href, entry.is_grant, entry.privilege, entry.ace_order, entry.created_at
FROM unnest($2::text[], $3::boolean[], $4::text[], $5::integer[], $6::timestamptz[])
     WITH ORDINALITY AS entry(principal_href, is_grant, privilege, ace_order, created_at, ordinal)
ORDER BY entry.ordinal`
		if _, err := tx.ExecContext(ctx, insertQ, resourcePath, pq.Array(principals), pq.Array(grants), pq.Array(privileges), pq.Array(positions), pq.Array(createdAts)); err != nil {
			return err
		}
	}

	if err := touchACLDependentState(ctx, tx, resourcePath); err != nil {
		return err
	}

	return nil
}

func touchACLDependentState(ctx context.Context, tx *sql.Tx, resourcePath string) error {
	return touchACLDependentStates(ctx, tx, []string{resourcePath})
}

// touchACLDependentStates marks every resource whose ACL changed as modified,
// so CTag and sync-collection clients re-read what they may access. It issues
// one CTag bump and one member update per collection however many of its
// resources changed; a change on the collection itself touches every member.
// A member is the one whose state path is the changed path exactly, as
// MemberStatePath gives it.
func touchACLDependentStates(ctx context.Context, tx *sql.Tx, resourcePaths []string) error {
	type collectionKey struct {
		kind string
		id   int64
	}
	var order []collectionKey
	byCollection := make(map[collectionKey]*aclTouchedMembers)
	for _, resourcePath := range resourcePaths {
		kind, id, isCollection, ok := aclResourceIdentity(resourcePath)
		if !ok {
			continue
		}
		key := collectionKey{kind: kind, id: id}
		members, seen := byCollection[key]
		if !seen {
			members = &aclTouchedMembers{}
			byCollection[key] = members
			order = append(order, key)
		}
		if isCollection {
			members.whole = true
			continue
		}
		members.paths = append(members.paths, resourcePath)
	}

	for _, key := range order {
		touch := touchCalendarACLStateTx
		if key.kind == CollectionKindAddressBook {
			touch = touchAddressBookACLStateTx
		}
		if err := touch(ctx, tx, key.id, byCollection[key]); err != nil {
			return err
		}
	}
	return nil
}

// aclTouchedMembers names the members of one collection an ACL change
// touches: all of them when whole is set, else those at paths.
type aclTouchedMembers struct {
	whole bool
	paths []string
}

// touchCalendarACLStateTx stamps the touched members of the calendar with
// their triggers leaving its row alone, then moves its CTag once. It holds the
// calendar's row before the first stamp, as every member write does
// (lockCollectionRowsTx), so no other write moves the sync token between a
// stamp and the commit. The move has to come last: each stamp is kept past the
// sync token the calendar held when the member was written, so only a token
// taken after every member write is past every stamp. An ACL whose calendar is
// gone, or never existed, has nothing to touch.
func touchCalendarACLStateTx(ctx context.Context, tx *sql.Tx, calendarID int64, members *aclTouchedMembers) error {
	if err := lockCollectionRowsTx(ctx, tx, "calendars", calendarID); err != nil {
		if errors.Is(err, ErrResourceStateChanged) {
			return nil
		}
		return err
	}
	if err := deferCalendarCTagTx(ctx, tx, calendarID, func() error {
		return touchACLMembersTx(ctx, tx, "events", "calendar_id", calendarID, members)
	}); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE calendars SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`, calendarID)
	return err
}

// touchAddressBookACLStateTx is touchCalendarACLStateTx for the contacts of
// an address book.
func touchAddressBookACLStateTx(ctx context.Context, tx *sql.Tx, addressBookID int64, members *aclTouchedMembers) error {
	if err := lockCollectionRowsTx(ctx, tx, "address_books", addressBookID); err != nil {
		if errors.Is(err, ErrResourceStateChanged) {
			return nil
		}
		return err
	}
	if err := deferAddressBookCTagTx(ctx, tx, addressBookID, func() error {
		return touchACLMembersTx(ctx, tx, "contacts", "address_book_id", addressBookID, members)
	}); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, `UPDATE address_books SET ctag = ctag + 1, updated_at = NOW() WHERE id = $1`, addressBookID)
	return err
}

func touchACLMembersTx(ctx context.Context, tx *sql.Tx, memberTable, collectionColumn string, collectionID int64, members *aclTouchedMembers) error {
	if members.whole {
		_, err := tx.ExecContext(ctx, `UPDATE `+memberTable+` SET last_modified = NOW() WHERE `+collectionColumn+` = $1`, collectionID)
		return err
	}
	slices.Sort(members.paths)
	paths := slices.Compact(members.paths)
	_, err := tx.ExecContext(ctx, `UPDATE `+memberTable+` SET last_modified = NOW() WHERE `+collectionColumn+` = $1 AND object_acl_path = ANY($2)`, collectionID, pq.Array(paths))
	return err
}

// aclResourceIdentity reads the collection an ACL path belongs to, and whether
// the path is the collection's own. The path is read as stored, neither
// cleaned nor trimmed, as MemberStatePath writes it.
func aclResourceIdentity(resourcePath string) (kind string, id int64, isCollection, ok bool) {
	for _, candidate := range []struct {
		prefix string
		kind   string
	}{
		{prefix: "/dav/calendars/", kind: CollectionKindCalendar},
		{prefix: "/dav/addressbooks/", kind: CollectionKindAddressBook},
	} {
		rest, found := strings.CutPrefix(resourcePath, candidate.prefix)
		if !found {
			continue
		}
		segment, member, _ := strings.Cut(rest, "/")
		id, err := strconv.ParseInt(segment, 10, 64)
		if err != nil {
			return "", 0, false, false
		}
		return candidate.kind, id, member == "", true
	}
	return "", 0, false, false
}

func (r *aclRepo) ListByResource(ctx context.Context, resourcePath string) ([]ACLEntry, error) {
	const q = `SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE resource_path=$1 ORDER BY ace_order, id`
	defer observeDB(ctx, "acl.list_by_resource")()
	rows, err := r.pool.QueryContext(ctx, q, resourcePath)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []ACLEntry
	for rows.Next() {
		var e ACLEntry
		if err := rows.Scan(&e.ID, &e.ResourcePath, &e.PrincipalHref, &e.IsGrant, &e.Privilege, &e.Position, &e.CreatedAt); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}

func (r *aclRepo) ListByResources(ctx context.Context, resourcePaths []string) ([]ACLEntry, error) {
	if len(resourcePaths) == 0 {
		return []ACLEntry{}, nil
	}
	const q = `SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE resource_path = ANY($1) ORDER BY resource_path, ace_order, id`
	defer observeDB(ctx, "acl.list_by_resources")()
	rows, err := r.pool.QueryContext(ctx, q, pq.Array(resourcePaths))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanACLEntries(rows)
}

func (r *aclRepo) ListByLeadingResources(ctx context.Context, resourcePaths []string, maxEntries int) (LeadingACLEntries, error) {
	if len(resourcePaths) == 0 {
		return LeadingACLEntries{}, nil
	}
	// One entry past the cap tells a read that left entries out from one that
	// holds exactly the cap.
	entries, err := r.listLeadingEntries(ctx, resourcePaths, maxEntries+1)
	if err != nil {
		return LeadingACLEntries{}, err
	}
	if len(entries) <= maxEntries {
		return LeadingACLEntries{Entries: entries, Read: len(resourcePaths)}, nil
	}
	// The last resource reached may have entries the read left out.
	cut := entries[len(entries)-1].ResourcePath
	if cut == resourcePaths[0] {
		entries, err = r.ListByResource(ctx, cut)
		return LeadingACLEntries{Entries: entries, Read: 1}, err
	}
	kept := slices.IndexFunc(entries, func(entry ACLEntry) bool { return entry.ResourcePath == cut })
	return LeadingACLEntries{Entries: entries[:kept], Read: slices.Index(resourcePaths, cut)}, nil
}

// listLeadingEntries reads the first limit entries of the ACLs of
// resourcePaths, in the order of the paths.
func (r *aclRepo) listLeadingEntries(ctx context.Context, resourcePaths []string, limit int) ([]ACLEntry, error) {
	const q = `SELECT e.id, e.resource_path, e.principal_href, e.is_grant, e.privilege, e.ace_order, e.created_at
FROM unnest($1::text[]) WITH ORDINALITY AS p(path, ord) JOIN acl_entries e ON e.resource_path = p.path
ORDER BY p.ord, e.ace_order, e.id LIMIT $2`
	defer observeDB(ctx, "acl.list_by_leading_resources")()
	rows, err := r.pool.QueryContext(ctx, q, pq.Array(resourcePaths), limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanACLEntries(rows)
}

func (r *aclRepo) ListByResourcesAndPrincipals(ctx context.Context, resourcePaths, principalHrefs []string) ([]ACLEntry, error) {
	if len(resourcePaths) == 0 || len(principalHrefs) == 0 {
		return []ACLEntry{}, nil
	}
	const q = `SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE resource_path = ANY($1) AND principal_href = ANY($2) ORDER BY resource_path, ace_order, id`
	defer observeDB(ctx, "acl.list_by_resources_and_principals")()
	rows, err := r.pool.QueryContext(ctx, q, pq.Array(resourcePaths), pq.Array(principalHrefs))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanACLEntries(rows)
}

// scanACLEntries reads ACL entry rows from a pool, snapshot or transaction
// read; the caller closes them.
func scanACLEntries(rows interface {
	Next() bool
	Scan(dest ...any) error
	Err() error
}) ([]ACLEntry, error) {
	var result []ACLEntry
	for rows.Next() {
		var entry ACLEntry
		if err := rows.Scan(&entry.ID, &entry.ResourcePath, &entry.PrincipalHref, &entry.IsGrant, &entry.Privilege, &entry.Position, &entry.CreatedAt); err != nil {
			return nil, err
		}
		result = append(result, entry)
	}
	return result, rows.Err()
}

func (r *aclRepo) ListByPrincipal(ctx context.Context, principalHref string) ([]ACLEntry, error) {
	const q = `SELECT id, resource_path, principal_href, is_grant, privilege, ace_order, created_at FROM acl_entries WHERE principal_href=$1 ORDER BY resource_path, ace_order, id`
	defer observeDB(ctx, "acl.list_by_principal")()
	rows, err := r.pool.QueryContext(ctx, q, principalHref)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var result []ACLEntry
	for rows.Next() {
		var e ACLEntry
		if err := rows.Scan(&e.ID, &e.ResourcePath, &e.PrincipalHref, &e.IsGrant, &e.Privilege, &e.Position, &e.CreatedAt); err != nil {
			return nil, err
		}
		result = append(result, e)
	}
	return result, rows.Err()
}

func (r *aclRepo) Delete(ctx context.Context, resourcePath string) error {
	const q = `DELETE FROM acl_entries WHERE resource_path=$1`
	defer observeDB(ctx, "acl.delete")()
	_, err := r.pool.ExecContext(ctx, q, resourcePath)
	return err
}

func (r *aclRepo) MoveResourcePath(ctx context.Context, fromPath, toPath string) error {
	if fromPath == toPath {
		return nil
	}
	defer observeDB(ctx, "acl.move_resource_path")()

	tx, err := r.pool.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()

	const deleteQ = `DELETE FROM acl_entries WHERE resource_path=$1`
	if _, err := tx.ExecContext(ctx, deleteQ, toPath); err != nil {
		return err
	}

	const moveQ = `UPDATE acl_entries SET resource_path=$1 WHERE resource_path=$2`
	if _, err := tx.ExecContext(ctx, moveQ, toPath, fromPath); err != nil {
		return err
	}

	return tx.Commit()
}

// EnsureDefaultCollections creates baseline calendar and address book when absent.
func (s *Store) EnsureDefaultCollections(ctx context.Context, userID int64) error {
	if err := s.ensureDefaultCalendar(ctx, userID); err != nil {
		return err
	}
	if err := s.ensureDefaultAddressBook(ctx, userID); err != nil {
		return err
	}
	return nil
}

func (s *Store) ensureDefaultCalendar(ctx context.Context, userID int64) error {
	defer observeDB(ctx, "calendars.ensure_default")()

	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// Serialize concurrent attempts for the same user
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, userID); err != nil {
		return err
	}

	var exists bool
	const checkQuery = `SELECT EXISTS (SELECT 1 FROM calendars WHERE user_id=$1)`
	if err := tx.QueryRowContext(ctx, checkQuery, userID).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return tx.Commit()
	}

	// A calendar another request creates as the segment Default would name
	// it, by the name Default or the slug default, holds that naming lock
	// until it commits, so the user may have one by the time it is held.
	defaultSlug := "default"
	if err := acquireDAVPathLocks(ctx, tx, collectionNamingLockPaths(CollectionKindCalendar, "Default", &defaultSlug)...); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, checkQuery, userID).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO calendars (user_id, name) VALUES ($1, 'Default')`, userID); err != nil {
		return err
	}

	return tx.Commit()
}

func (s *Store) ensureDefaultAddressBook(ctx context.Context, userID int64) error {
	defer observeDB(ctx, "address_books.ensure_default")()

	tx, err := s.BeginTx(ctx, pathLockedTxOptions())
	if err != nil {
		return err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock($1)`, userID); err != nil {
		return err
	}

	var exists bool
	const checkQuery = `SELECT EXISTS (SELECT 1 FROM address_books WHERE user_id=$1)`
	if err := tx.QueryRowContext(ctx, checkQuery, userID).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return tx.Commit()
	}

	// An address book another request creates holds the same path until it
	// commits, so the user may have one by the time it is held.
	if err := lockAddressBookCreationTx(ctx, tx, userID); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, checkQuery, userID).Scan(&exists); err != nil {
		return err
	}
	if exists {
		return tx.Commit()
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO address_books (user_id, name) VALUES ($1, 'Contacts')`, userID); err != nil {
		return err
	}

	return tx.Commit()
}

// Now returns a UTC timestamp to keep updates consistent.
func Now() time.Time {
	return time.Now().UTC()
}

type rowScanner func(dest ...any) error

func nullableString(value sql.NullString) *string {
	if !value.Valid {
		return nil
	}
	v := value.String
	return &v
}

// nullableStringArray keeps the distinction between an unset column and an empty
// list: an empty Go slice would otherwise round-trip as '{}', which reads as a
// collection that accepts nothing rather than one carrying no restriction.
func nullableStringArray(values []string) any {
	if values == nil {
		return nil
	}
	return pq.StringArray(values)
}

func nullableTime(value sql.NullTime) *time.Time {
	if !value.Valid {
		return nil
	}
	v := value.Time
	return &v
}

func scanEvent(scan rowScanner) (Event, error) {
	var ev Event
	var summary sql.NullString
	var description sql.NullString
	var location sql.NullString
	var dtstart sql.NullTime
	var dtend sql.NullTime
	if err := scan(&ev.ID, &ev.CalendarID, &ev.UID, &ev.ResourceName, &ev.RawICAL, &ev.ETag, &summary, &description, &location, &dtstart, &dtend, &ev.AllDay, &ev.LastModified); err != nil {
		return Event{}, err
	}
	ev.Summary = nullableString(summary)
	ev.Description = nullableString(description)
	ev.Location = nullableString(location)
	ev.DTStart = nullableTime(dtstart)
	ev.DTEnd = nullableTime(dtend)
	return ev, nil
}

func scanContact(scan rowScanner) (Contact, error) {
	var c Contact
	var displayName sql.NullString
	var primaryEmail sql.NullString
	var birthday sql.NullTime
	if err := scan(&c.ID, &c.AddressBookID, &c.UID, &c.ResourceName, &c.RawVCard, &c.ETag, &displayName, &primaryEmail, &birthday, &c.LastModified); err != nil {
		return Contact{}, err
	}
	// Rows written before blank names were normalized on write still hold them.
	if strings.TrimSpace(displayName.String) == "" {
		displayName.Valid = false
	}
	c.DisplayName = nullableString(displayName)
	c.PrimaryEmail = nullableString(primaryEmail)
	c.Birthday = nullableTime(birthday)
	if c.Birthday != nil && c.Birthday.Year() == legacyNoYearBirthdayYear {
		normalized := time.Date(NoYearBirthdayYear, c.Birthday.Month(), c.Birthday.Day(), 0, 0, 0, 0, time.UTC)
		c.Birthday = &normalized
	}
	return c, nil
}

func scanAppPassword(scan rowScanner) (AppPassword, error) {
	var t AppPassword
	var digestMD5HA1 sql.NullString
	var digestSHA256HA1 sql.NullString
	var expiresAt sql.NullTime
	var revokedAt sql.NullTime
	var lastUsedAt sql.NullTime
	if err := scan(&t.ID, &t.UserID, &t.Label, &t.TokenHash, &digestMD5HA1, &digestSHA256HA1, &t.CreatedAt, &expiresAt, &revokedAt, &lastUsedAt); err != nil {
		return AppPassword{}, err
	}
	t.ExpiresAt = nullableTime(expiresAt)
	t.DigestMD5HA1 = nullableString(digestMD5HA1)
	t.DigestSHA256HA1 = nullableString(digestSHA256HA1)
	t.RevokedAt = nullableTime(revokedAt)
	t.LastUsedAt = nullableTime(lastUsedAt)
	return t, nil
}

func scanSession(scan rowScanner) (Session, error) {
	var s Session
	var userAgent sql.NullString
	var ipAddress sql.NullString
	if err := scan(&s.ID, &s.UserID, &userAgent, &ipAddress, &s.CreatedAt, &s.ExpiresAt, &s.LastSeenAt); err != nil {
		return Session{}, err
	}
	s.UserAgent = nullableString(userAgent)
	s.IPAddress = nullableString(ipAddress)
	return s, nil
}

// parseICalFields derives the indexed columns of an event from its body, for a
// writer that hands the store none: the master VEVENT's text properties, and
// its dates read through ical.ObjectTimes with the end ical.StoredEventEnd
// stores, as the DAV layer's analysis of the same body derives them.
func parseICalFields(raw string) (summary, description, location *string, dtstart, dtend *time.Time, allDay bool) {
	component := icalpkg.PrimaryVEventComponent(raw)
	if component == nil {
		return nil, nil, nil, nil, nil, false
	}
	summary, description, location = componentText(component, icalpkg.UnescapeText)
	times := icalpkg.NewObjectTimes(icalpkg.UnfoldLines(raw), nil, nil)
	if property, ok := icalpkg.ComponentProperty(component, "DTSTART"); ok {
		if parsed, ok := times.ResolvePropertyTime(property.KeyPart, property.Value); ok {
			dtstart = &parsed
			allDay = len(strings.TrimSpace(property.Value)) == len("20060102") || icalpkg.PropertyParamEquals(property.KeyPart, "VALUE", "DATE")
		}
	}
	if property, ok := icalpkg.ComponentProperty(component, "DTEND"); ok {
		if parsed, ok := times.ResolvePropertyTime(property.KeyPart, property.Value); ok {
			dtend = &parsed
		}
	}
	_, hasDuration := icalpkg.ComponentProperty(component, "DURATION")
	dtend = icalpkg.StoredEventEnd(dtstart, allDay, dtend, hasDuration)
	return summary, description, location, dtstart, dtend, allDay
}

// parseICalText reads the text columns of raw as the DAV validation that
// accepted it does, which drops the white space ending a content line before it
// unescapes the value: an escaped newline there is text, and is kept.
func parseICalText(raw string) (summary, description, location *string) {
	component := icalpkg.PrimaryVEventComponent(raw)
	if component == nil {
		return nil, nil, nil
	}
	return componentText(component, func(value string) string {
		return icalpkg.UnescapeText(strings.TrimRightFunc(value, unicode.IsSpace))
	})
}

// componentText reads component's text columns, each value through read.
func componentText(component *icalpkg.Component, read func(value string) string) (summary, description, location *string) {
	text := func(name string) *string {
		property, ok := icalpkg.ComponentProperty(component, name)
		if !ok {
			return nil
		}
		return util.StrPtr(read(property.Value))
	}
	return text("SUMMARY"), text("DESCRIPTION"), text("LOCATION")
}

// recurrenceBoundsFromICal computes the recurrence_start and recurrence_until
// values persisted for an event. The start is the earliest known recurring
// instance start, or a low sentinel when it cannot be computed safely. The until
// is the end of the last recurring instance, a far-future sentinel for unbounded
// or not-confidently-bounded rules, or nil for non-recurring events. Neither
// value may exclude a row that in-memory recurrence expansion would match.
func recurrenceBoundsFromICal(ical string) (*time.Time, *time.Time) {
	bounds := icalpkg.ConservativeRecurrenceBounds(ical)
	if !bounds.Recurring {
		return nil, nil
	}
	start := bounds.Start
	until := bounds.Until
	if bounds.StartUnknown {
		sentinel := icalpkg.RecurrenceStartSentinel
		start = &sentinel
	}
	if bounds.UntilUnknown {
		sentinel := icalpkg.RecurrenceUntilSentinel
		until = &sentinel
	}
	return start, until
}

// parseVCardFields extracts display_name, primary_email, and birthday from raw
// vCard data. Each comes from the first FN, EMAIL and BDAY, which is what the
// contact form shows and a structured edit rewrites. An FN holding no name is
// no display name.
func parseVCardFields(raw string) (*string, *string, *time.Time) {
	var displayName, primaryEmail *string
	var birthday *time.Time
	seenFN, seenBirthday := false, false

	for _, contentLine := range vcard.ContentLines(raw) {
		line, ok := vcard.ParseLine(contentLine)
		if !ok {
			continue
		}
		switch strings.ToUpper(line.Name) {
		case "FN":
			if !seenFN {
				seenFN = true
				if name := truncateUTF8(vcard.UnescapeText(line.Value), maxDisplayNameOctets); strings.TrimSpace(name) != "" {
					displayName = util.StrPtr(name)
				}
			}
		case "EMAIL":
			if primaryEmail == nil {
				primaryEmail = util.StrPtr(strings.TrimSpace(line.Value))
			}
		case "BDAY":
			if !seenBirthday {
				seenBirthday = true
				birthday = parseVCardBirthday(line)
			}
		}
	}

	return displayName, primaryEmail, birthday
}

// truncateUTF8 cuts s to at most n octets without splitting a character.
func truncateUTF8(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// parseVCardBirthday reads a BDAY line as vcard.ParseDateProperty does. A
// birthday without a year is stored in NoYearBirthdayYear.
func parseVCardBirthday(line vcard.Line) *time.Time {
	date, ok := vcard.ParseDateProperty(line)
	if !ok {
		return nil
	}
	year := date.Year
	if !date.HasYear {
		year = NoYearBirthdayYear
	}
	birthday := time.Date(year, date.Month, date.Day, 0, 0, 0, 0, time.UTC)
	return &birthday
}
