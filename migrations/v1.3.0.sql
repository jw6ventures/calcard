-- v1.3.0: per-user first day of the week for the calendar grids. 0 is Sunday,
-- as JavaScript's Date.getDay() and Go's time.Weekday number it, so every
-- existing user keeps the Sunday-first layout they had.

ALTER TABLE users ADD COLUMN IF NOT EXISTS week_start SMALLINT NOT NULL DEFAULT 0;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conrelid = 'users'::regclass AND conname = 'users_week_start_check'
    ) THEN
        ALTER TABLE users ADD CONSTRAINT users_week_start_check CHECK (week_start BETWEEN 0 AND 6);
    END IF;
END $$;

-- The label a client gives an address book (DAV:displayname), stored apart
-- from name, the URL segment the book answers at, so setting it never moves
-- the book. Existing books keep none and are shown by their name.
ALTER TABLE address_books ADD COLUMN IF NOT EXISTS display_name TEXT;

-- The xml:lang RFC 4918 section 4.3 requires a server to return with the
-- property value it was set with, as calendars.description_lang holds it for a
-- calendar's description. NULL means no language, which is all that is known
-- of the values stored before. An earlier release still running against this
-- schema neither reads nor copies them.
ALTER TABLE calendars ADD COLUMN IF NOT EXISTS name_lang TEXT;
ALTER TABLE address_books ADD COLUMN IF NOT EXISTS display_name_lang TEXT;
ALTER TABLE address_books ADD COLUMN IF NOT EXISTS description_lang TEXT;
ALTER TABLE dav_dead_properties ADD COLUMN IF NOT EXISTS lang TEXT;

-- A transaction that writes many contacts of one address book can set
-- calcard.defer_address_book_ctag to the book's id and move the CTag once
-- itself, as increment_calendar_ctag lets one do for a calendar; db.sql
-- carries why. A writer that never sets it, such as an earlier release still
-- running against this schema, moves the CTag per contact as before.
CREATE OR REPLACE FUNCTION increment_address_book_ctag()
RETURNS TRIGGER AS $$
DECLARE
    deferred TEXT := current_setting('calcard.defer_address_book_ctag', true);
BEGIN
    IF TG_OP = 'DELETE' THEN
        IF deferred IS DISTINCT FROM OLD.address_book_id::text THEN
            UPDATE address_books SET ctag = ctag + 1 WHERE id = OLD.address_book_id;
        END IF;
        INSERT INTO deleted_resources (resource_type, collection_id, uid, resource_name)
        VALUES ('contact', OLD.address_book_id, OLD.uid, OLD.resource_name);
        RETURN OLD;
    ELSE
        IF deferred IS DISTINCT FROM NEW.address_book_id::text THEN
            UPDATE address_books SET ctag = ctag + 1 WHERE id = NEW.address_book_id;
        END IF;
        RETURN NEW;
    END IF;
END;
$$ LANGUAGE plpgsql;

-- The ACL a deleted contact held when it denied anyone anything, in ACE order,
-- and NULL otherwise. Deleting a contact clears its acl_entries, so without
-- this a sync could not tell that a sharee was never allowed to learn its name.
ALTER TABLE deleted_resources ADD COLUMN IF NOT EXISTS denying_acl JSONB;

-- stamp_deleted_resource as v1.2.0 defined it, now recording that ACL too;
-- db.sql carries why. Contacts deleted before this ran left no record of who
-- was denied them, so their tombstones stay decided by the address book's ACL
-- until the sync history retention prunes them.
CREATE OR REPLACE FUNCTION stamp_deleted_resource()
RETURNS TRIGGER AS $$
DECLARE
    stamped TIMESTAMPTZ;
BEGIN
    IF NEW.resource_type = 'event' THEN
        UPDATE calendars SET updated_at = clock_timestamp() WHERE id = NEW.collection_id
        RETURNING updated_at INTO stamped;
    ELSIF NEW.resource_type = 'contact' THEN
        UPDATE address_books SET updated_at = clock_timestamp() WHERE id = NEW.collection_id
        RETURNING updated_at INTO stamped;
        SELECT jsonb_agg(jsonb_build_object('principal_href', principal_href, 'is_grant', is_grant,
                                            'privilege', privilege) ORDER BY ace_order, id)
        INTO NEW.denying_acl
        FROM acl_entries
        WHERE resource_path = '/dav/addressbooks/' || NEW.collection_id::text || '/' || COALESCE(NULLIF(NEW.resource_name, ''), NEW.uid)
        HAVING NOT bool_and(is_grant);
    END IF;
    NEW.deleted_at = COALESCE(stamped, clock_timestamp());
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- Cut every contact's display_name to what a write stores now.
--
-- display_name is the card's FN, kept for sorting and search, and a write cuts
-- it to 1,024 octets of UTF-8 at a character boundary, storing none when what
-- is left is blank (parseVCardFields, internal/store). v1.1.9 and v1.2.0
-- stored the whole FN, and a name that fit an entry of their
-- idx_contacts_display_name can overflow one of idx_contacts_list_order
-- below, which carries the row id beside it, and fail the upgrade. A name is
-- cut as truncateUTF8 cuts it: before the 1,025th octet of its UTF-8 form, or
-- before the start of the character holding that octet, which lies within the
-- four octets ahead of it. Blank is Go's unicode.IsSpace. Only names longer
-- than the limit are read: one of no more than 256 octets in the database's
-- encoding holds no more than 256 characters, none longer than four octets in
-- UTF-8. A cut name is within the limit, so the statement can run again.
--
-- The names are cut by rewriting the column, not by an UPDATE: an index built
-- later in the transaction that updated a row still indexes the version the
-- update replaced, so the index would fail on the long name all the same. The
-- rewrite keeps the column's type and collation, holds an ACCESS EXCLUSIVE
-- lock on contacts while it copies the table and rebuilds its indexes, and is
-- skipped when no name is too long, as on every installation a write of this
-- release has populated. It fires no trigger: the card, its ETag and its
-- last_modified stay as they are, and no address book's CTag or sync token
-- moves, so no client syncing fetches a card it already holds.
DO $display_names$
DECLARE
    display_name_collation TEXT;
BEGIN
IF EXISTS (
    SELECT 1 FROM contacts
    WHERE octet_length(display_name) > 256 AND octet_length(convert_to(display_name, 'UTF8')) > 1024
) THEN
    CREATE FUNCTION pg_temp.v130_cut_display_name(full_name TEXT) RETURNS TEXT
    LANGUAGE sql IMMUTABLE STRICT AS $cut$
        SELECT CASE WHEN cut.name ~ $re$^[\t\n\v\f\r \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*$$re$ THEN NULL
                    ELSE cut.name END
        FROM (SELECT convert_to(full_name, 'UTF8') AS octets) AS utf8
        CROSS JOIN LATERAL (
            SELECT convert_from(substring(utf8.octets FROM 1 FOR max(boundary.octet)), 'UTF8') AS name
            FROM generate_series(1021, 1024) AS boundary(octet)
            WHERE get_byte(utf8.octets, boundary.octet) & 192 <> 128
        ) AS cut
    $cut$;

    SELECT format('%I.%I', nsp.nspname, coll.collname) INTO display_name_collation
    FROM pg_attribute AS attr
    JOIN pg_collation AS coll ON coll.oid = attr.attcollation
    JOIN pg_namespace AS nsp ON nsp.oid = coll.collnamespace
    WHERE attr.attrelid = 'contacts'::regclass AND attr.attname = 'display_name';

    EXECUTE format($alter$
        ALTER TABLE contacts ALTER COLUMN display_name TYPE TEXT COLLATE %s
            USING CASE WHEN octet_length(display_name) > 256 AND octet_length(convert_to(display_name, 'UTF8')) > 1024
                       THEN pg_temp.v130_cut_display_name(display_name)
                       ELSE display_name END
    $alter$, display_name_collation);

    DROP FUNCTION pg_temp.v130_cut_display_name(TEXT);
END IF;
END
$display_names$;

-- Indexes for reads that scanned or sorted whole tables: a user's own
-- calendars, a page of the contact list, and a collection's dead properties by
-- path prefix; db.sql carries what each serves. Each build holds a SHARE lock
-- on its table, which blocks writes to it, not reads, until the build ends;
-- the server runs this before it accepts requests. Each costs one pass over
-- its table: contacts is the largest of the three on most installations.
CREATE INDEX IF NOT EXISTS idx_calendars_user_id ON calendars (user_id);

CREATE INDEX IF NOT EXISTS idx_contacts_list_order
    ON contacts (address_book_id, LOWER(COALESCE(display_name, '')), id);

CREATE INDEX IF NOT EXISTS idx_dav_dead_properties_path_name_pattern
    ON dav_dead_properties (resource_path text_pattern_ops, namespace_uri, local_name);

-- The primary key leads with resource_path, so this index served no lookup
-- the key does not, and PostgreSQL chose it to read a page of a resource's
-- properties, reading and sorting all of them where the key gives the page in
-- order. The drop locks the table against reads and writes until this file's
-- transaction commits.
DROP INDEX IF EXISTS idx_dav_dead_properties_resource;

-- The pattern index above replaces this one, on the path alone.
DROP INDEX IF EXISTS idx_dav_dead_properties_resource_path_pattern;

-- Widen the recurrence bounds of every object whose master does not recur
-- but carries an override, so they cover the master.
--
-- The reports match a VEVENT carrying no RRULE or RDATE beside an override of
-- its UID at its own DTSTART as well as at the override's, whether or not the
-- override names that DTSTART, and so do the calendar views. Earlier writes
-- bounded such an object by its overrides alone, so the time-range narrowing
-- on COALESCE(recurrence_start, dtstart, ...) and COALESCE(recurrence_until,
-- dtend, ...) dropped it from every range holding the master but no override.
-- A write now bounds it by both (ical.ConservativeRecurrenceBoundsOf); the
-- rows written before are widened here to cover the master as the columns and
-- its DURATION record it, and the next write of each stores its exact bounds.
--
-- A row is read when its columns show its bounds can miss what they hold:
--   - recurrence_start later than dtstart, or recurrence_until earlier than
--     dtend: dtstart and dtend are the master's own, read as the bounds are;
--   - no dtend, which a DURATION leaves to the body, and a finite
--     recurrence_until;
--   - no dtstart -- a VTODO or VJOURNAL, which the columns do not describe,
--     or a master whose DTSTART does not resolve -- and bounds other than the
--     sentinels.
-- It is widened only when its body carries RECURRENCE-ID and a VEVENT, VTODO
-- or VJOURNAL whose own properties make it no series: none of RDATE and
-- RECURRENCE-ID, and no RRULE or a first RRULE whose value is blank, which
-- recurs no more than none to a write. A series' bounds already hold its
-- master, finite or not, so a series with overrides -- a completed one whose
-- DURATION leaves dtend empty among them -- keeps them, and stays out of the
-- ranges after it. A component is read from its own BEGIN line to its own END
-- line, as the v1.2.0 recurrence repair reads it, so a VTIMEZONE's rules are
-- no master's; its own properties are those named at the start of a line
-- outside the components nested in it, as a write reads them, so neither an
-- RRULE of an X- component nor a VALARM's DURATION is the master's; and a
-- property's value starts after the first colon outside a quoted parameter.
-- RECURRENCE-ID quoted in a value admits a row that needed nothing.
--
-- The start is widened to dtstart, or opened to the sentinel without one. The
-- end is widened to dtend; without one, to where each master's own DURATION
-- ends it, as ical.ConservativeRecurrenceBoundsOf ends a master: dtstart plus
-- that DURATION -- a DATE master's to the end of the last day it reaches
-- into, as ical.DurationDays reads it -- and the latest of them where there
-- are several masters. A master's own DURATION is one on its own lines, not
-- on those of a component nested in it, such as a VALARM's, and an
-- override's is not its master's: the stored bounds already hold the
-- overrides. A day of a DURATION is 24 hours there, whatever the session's
-- time zone; the statement after this one adds what a clock change can make
-- it last beyond them. A master giving DURATION more than once,
-- none, one no interval reads, as the v1.2.0 bound repair judges it, or one
-- not above zero, opens the end to the sentinel, as a write does; so does a
-- row without dtstart. A row is written only when its bounds change, and
-- widened bounds are bounds the same row widens to again, so the statement
-- can run again.
--
-- The body is unfolded first, as the v1.2.0 recurrence repair reads it, so a
-- fold inside the property name still names it, and read under the "C"
-- collation, so the names match without regard to ASCII case whatever the
-- collation of raw_ical: under another, the case mapping can differ, as a
-- Turkish one's does for I, and a nondeterministic one refuses every regular
-- expression. The columns are tested before the body is unfolded, so only the
-- rows they admit are read, and the cheap RECURRENCE-ID test before the
-- components are split.
--
-- A recurring object holding a VTODO placed by its DUE alone is opened to both
-- sentinels, as a write now stores it. Earlier writes took its start from its
-- RDATEs or RECURRENCE-IDs, which can follow the DUE, and the time-range
-- narrowing then dropped it from the range holding the DUE. Such a VTODO is
-- one whose own properties name a DUE and no DTSTART; its row has no dtstart,
-- and only one whose bounds are not the sentinels already is read. A row both
-- repairs reach is opened to the same sentinels by either.
--
-- Only the bounds change: the object, its ETag and its last_modified stay as
-- they are, so trg_events_touch_last_modified is off while the rows are
-- widened and no client syncing by token fetches an object it already holds.
-- trg_events_increment_ctag is off too, and each calendar widened is moved
-- once afterwards, as the v1.2.0 repairs move theirs: a client that checks
-- the CTag before asking for a time range asks again and finds the master.
-- The move also moves the sync token, past which no member is stamped, so a
-- client syncing from the old token is told of nothing. The statement and
-- both trigger changes are one statement, so no trigger is left off.
DO $single_instance_bounds$
BEGIN
ALTER TABLE events DISABLE TRIGGER trg_events_touch_last_modified;
ALTER TABLE events DISABLE TRIGGER trg_events_increment_ctag;

WITH widened AS (
    UPDATE events
        SET recurrence_start = repair.recurrence_start,
            recurrence_until = repair.recurrence_until
        FROM (
            SELECT candidate.id,
                   CASE WHEN candidate.dtstart IS NULL THEN '1900-01-01T00:00:00Z'
                        ELSE LEAST(candidate.recurrence_start, candidate.dtstart) END AS recurrence_start,
                   CASE WHEN candidate.dtstart IS NULL THEN '9999-12-31T23:59:59Z'
                        WHEN candidate.dtend IS NOT NULL THEN GREATEST(candidate.recurrence_until, candidate.dtend)
                        WHEN master.ends_known THEN GREATEST(candidate.recurrence_until, LEAST(
                            candidate.dtstart + make_interval(secs => CASE
                                WHEN candidate.all_day THEN ceil(master.seconds / 86400) * 86400
                                ELSE master.seconds END),
                            '9999-12-31T23:59:59Z'))
                        ELSE '9999-12-31T23:59:59Z'
                   END AS recurrence_until
            FROM events AS candidate
            CROSS JOIN LATERAL (
                SELECT regexp_replace(candidate.raw_ical COLLATE "C", E'(?:\\r\\n?|\\n)[ \\t]', '', 'g') AS body
                OFFSET 0
            ) AS unfolded
            -- The masters of the body: its VEVENT, VTODO and VJOURNAL
            -- components that do not recur, and the longest instance they
            -- end, known only when each ends its own.
            CROSS JOIN LATERAL (
                SELECT count(*) AS components,
                       bool_and(own.seconds IS NOT NULL) AS ends_known,
                       max(own.seconds) AS seconds
                FROM regexp_matches(CASE WHEN unfolded.body ~* 'RECURRENCE-ID' THEN unfolded.body ELSE '' END,
                    $re$(?<![^\r\n])BEGIN:(?=[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*(?:VEVENT|VTODO|VJOURNAL)[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*(?:\r|\n|$))(.*?)(?:(?<![^\r\n])END:(?=[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*(?:VEVENT|VTODO|VJOURNAL)[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*(?:\r|\n|$))|$)$re$, 'gi') AS component(match)
                -- The component's own properties, on the lines outside the
                -- components nested in it, which a BEGIN line opens and an
                -- END line closes: whether one makes it recur, and the length
                -- of the one instance it is otherwise -- its single DURATION
                -- above zero.
                CROSS JOIN LATERAL (
                    SELECT bool_or(property.dated) AS dated,
                           (array_agg(property.rrule ORDER BY line.n) FILTER (WHERE property.rrule IS NOT NULL))[1] AS rrule,
                           CASE WHEN count(property.duration) = 1 AND max(duration.seconds) > 0 THEN max(duration.seconds) END AS seconds
                    FROM (
                        SELECT line.text, line.n,
                               sum(CASE WHEN line.text ~* '^BEGIN:' THEN 1 WHEN line.text ~* '^END:' THEN -1 ELSE 0 END)
                                   OVER (ORDER BY line.n) AS depth
                        FROM regexp_split_to_table(component.match[1], E'\\r\\n?|\\n') WITH ORDINALITY AS line(text, n)
                    ) AS line
                    CROSS JOIN LATERAL (
                        SELECT line.text ~* $re$^[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*(?:RECURRENCE-ID(?:;|[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*:)|RDATE(?:;|[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*(?::|$)))$re$ AS dated,
                               substring(line.text FROM $re$(?i)^[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*RRULE(?:;(?:[^":]|"[^"]*")*|[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*):(.*)$$re$) AS rrule,
                               substring(line.text FROM $re$(?i)^[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*DURATION(?:[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*;.*)?[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*:[ \t]*(.*)$$re$) AS duration
                    ) AS property
                    CROSS JOIN LATERAL (
                        SELECT CASE WHEN property.duration ~* $re$^\+?P(?:[0-9]{1,6}W|[0-9]{1,6}D(?:T(?=[0-9])(?:[0-9]{1,6}H)?(?:[0-9]{1,6}M)?(?:[0-9]{1,6}S)?)?|T(?=[0-9])(?:[0-9]{1,6}H)?(?:[0-9]{1,6}M)?(?:[0-9]{1,6}S)?)[ \t]*$$re$
                                    THEN extract(epoch FROM upper(btrim(property.duration, E'+ \t'))::interval)::double precision END AS seconds
                    ) AS duration
                    WHERE line.depth <= 0
                ) AS own
                WHERE NOT own.dated
                  AND (own.rrule IS NULL OR own.rrule ~ $re$^[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*$$re$)
            ) AS master
            WHERE candidate.recurrence_start IS NOT NULL
              AND CASE
                  WHEN candidate.dtstart IS NULL THEN candidate.recurrence_start <> '1900-01-01T00:00:00Z'
                                                      OR candidate.recurrence_until <> '9999-12-31T23:59:59Z'
                  WHEN candidate.dtend IS NULL THEN candidate.recurrence_start > candidate.dtstart
                                                    OR candidate.recurrence_until <> '9999-12-31T23:59:59Z'
                  ELSE candidate.recurrence_start > candidate.dtstart OR candidate.recurrence_until < candidate.dtend
              END
              AND master.components > 0
        ) AS repair
        WHERE events.id = repair.id
          AND (events.recurrence_start, events.recurrence_until)
              IS DISTINCT FROM (repair.recurrence_start, repair.recurrence_until)
        RETURNING events.calendar_id
),
opened AS (
    UPDATE events
        SET recurrence_start = '1900-01-01T00:00:00Z',
            recurrence_until = '9999-12-31T23:59:59Z'
        FROM (
            SELECT candidate.id
            FROM events AS candidate
            CROSS JOIN LATERAL (
                SELECT regexp_replace(candidate.raw_ical COLLATE "C", E'(?:\\r\\n?|\\n)[ \\t]', '', 'g') AS body
                OFFSET 0
            ) AS unfolded
            WHERE candidate.dtstart IS NULL
              AND candidate.recurrence_start IS NOT NULL
              AND (candidate.recurrence_start <> '1900-01-01T00:00:00Z'
                   OR candidate.recurrence_until <> '9999-12-31T23:59:59Z')
              AND EXISTS (
                  SELECT 1
                  FROM regexp_matches(unfolded.body,
                      $re$(?<![^\r\n])BEGIN:(?=[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*VTODO[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*(?:\r|\n|$))(.*?)(?:(?<![^\r\n])END:(?=[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*VTODO[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*(?:\r|\n|$))|$)$re$, 'gi') AS component(match)
                  CROSS JOIN LATERAL (
                      SELECT bool_or(line.text ~* $re$^[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*DUE(?:;|[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*:)$re$) AS due,
                             bool_or(line.text ~* $re$^[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*DTSTART(?:;|[\t\v\f \x85\xa0\x1680\x2000-\x200a\x2028\x2029\x202f\x205f\x3000]*:)$re$) AS dtstart
                      FROM (
                          SELECT line.text,
                                 sum(CASE WHEN line.text ~* '^BEGIN:' THEN 1 WHEN line.text ~* '^END:' THEN -1 ELSE 0 END)
                                     OVER (ORDER BY line.n) AS depth
                          FROM regexp_split_to_table(component.match[1], E'\\r\\n?|\\n') WITH ORDINALITY AS line(text, n)
                      ) AS line
                      WHERE line.depth <= 0
                  ) AS own
                  WHERE own.due AND NOT own.dtstart
              )
        ) AS repair
        WHERE events.id = repair.id
        RETURNING events.calendar_id
)
UPDATE calendars
    SET ctag = ctag + 1,
        updated_at = GREATEST(clock_timestamp(), updated_at + interval '1 microsecond')
    WHERE id IN (SELECT calendar_id FROM widened UNION ALL SELECT calendar_id FROM opened);

ALTER TABLE events ENABLE TRIGGER trg_events_increment_ctag;
ALTER TABLE events ENABLE TRIGGER trg_events_touch_last_modified;
END
$single_instance_bounds$;

-- Move the end of the stored bounds a day later for every recurring object that
-- writes a DURATION.
--
-- Earlier releases read a day of a DURATION as 24 hours. RFC 5545 §3.3.6 has it
-- keep the local time, so one across a clock change can last longer, and the
-- last instance then ends after the recurrence_until stored for it: the
-- time-range narrowing would leave the object out of the hours in between
-- until its next write. Clock changes are hours long, so a day covers them.
--
-- A row is widened when its recurrence_until is finite -- neither NULL nor the
-- sentinel, past which there is nothing to widen -- and its body, unfolded and
-- read under the "C" collation as the statement above reads it, holds the word
-- DURATION, in whichever component. That widens rows whose DURATION counts no
-- days, or belongs to an alarm: a bound later than the last end costs a range
-- one candidate the exact reading then leaves out, and the next write of the
-- object stores its exact bound. Running the statement again widens the bound
-- by another day, up to the sentinel, and never narrows it.
--
-- Only the bound changes, so the triggers are off and each calendar is moved
-- once, as above.
DO $duration_bounds$
BEGIN
ALTER TABLE events DISABLE TRIGGER trg_events_touch_last_modified;
ALTER TABLE events DISABLE TRIGGER trg_events_increment_ctag;

WITH widened AS (
    UPDATE events
        SET recurrence_until = LEAST(recurrence_until + interval '24 hours', '9999-12-31T23:59:59Z')
        WHERE recurrence_until < '9999-12-31T23:59:59Z'
          AND regexp_replace(raw_ical COLLATE "C", E'(?:\\r\\n?|\\n)[ \\t]', '', 'g') ~* 'DURATION'
        RETURNING calendar_id
)
UPDATE calendars
    SET ctag = ctag + 1,
        updated_at = GREATEST(clock_timestamp(), updated_at + interval '1 microsecond')
    WHERE id IN (SELECT calendar_id FROM widened);

ALTER TABLE events ENABLE TRIGGER trg_events_increment_ctag;
ALTER TABLE events ENABLE TRIGGER trg_events_touch_last_modified;
END
$duration_bounds$;

-- Bound the DAV state earlier releases stored without a limit.
--
-- A LOCK stored a DAV:owner of any length, which every resource the lock
-- covers reports. A write now refuses one longer than 2 KiB; a stored one is
-- blanked, and the lock itself stays, as does its token.
UPDATE locks SET owner_info = '' WHERE octet_length(owner_info) > 2048;

-- Serves the count of one user's active locks each LOCK takes.
CREATE INDEX IF NOT EXISTS idx_locks_user ON locks(user_id, expires_at);

-- An ACL request stored one row per privilege it named, repeats included. The
-- first entry that matches decides, so an entry repeating an earlier one of
-- its resource decides nothing, and no access changes with its removal.
DELETE FROM acl_entries
    WHERE id IN (
        SELECT id
        FROM (
            SELECT id, row_number() OVER (
                PARTITION BY resource_path, principal_href, is_grant, privilege
                ORDER BY ace_order, id
            ) AS occurrence
            FROM acl_entries
        ) AS ranked
        WHERE occurrence > 1
    );

UPDATE application SET value = 'v1.3.0' WHERE key = 'version';
