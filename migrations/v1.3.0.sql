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

-- Indexes for reads that scanned or sorted whole tables: a user's own
-- calendars, a page of the contact list, and a collection's dead properties by
-- path prefix; db.sql carries what each serves. Each build holds a SHARE lock
-- on its table, which blocks writes to it, not reads, until the build ends;
-- the server runs this before it accepts requests. Each costs one pass over
-- its table: contacts is the largest of the three on most installations.
CREATE INDEX IF NOT EXISTS idx_calendars_user_id ON calendars (user_id);

CREATE INDEX IF NOT EXISTS idx_contacts_list_order
    ON contacts (address_book_id, LOWER(COALESCE(display_name, '')), id);

CREATE INDEX IF NOT EXISTS idx_dav_dead_properties_resource_path_pattern
    ON dav_dead_properties (resource_path text_pattern_ops);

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
-- rows written before are widened here to cover the master as dtstart and
-- dtend record it, and the next write of each stores its exact bounds.
--
-- Every object of the class carries an override, and its bounds miss its
-- master, so a row is widened when its body carries RECURRENCE-ID and its
-- columns show the bounds can miss what they hold:
--   - recurrence_start later than dtstart, or recurrence_until earlier than
--     dtend: dtstart and dtend are the master's own, read as the bounds are;
--   - no dtend, which a DURATION leaves to the body: a finite
--     recurrence_until is opened to the sentinel;
--   - no dtstart -- a VTODO or VJOURNAL, which the columns do not describe,
--     or a master whose DTSTART does not resolve -- and bounds other than the
--     sentinels: both are opened.
-- A series already bounds its master's dtstart and dtend, so a row whose
-- master recurs is widened only in the last two shapes, which only keeps it
-- a candidate for more ranges. The body is unfolded first, as the v1.2.0
-- recurrence repair reads it, so a fold inside the property name still
-- names it; RECURRENCE-ID quoted in a value admits a row that needed nothing.
-- The CASE tests the columns before the body is unfolded, so only the rows
-- the columns admit are read. A widened row no longer meets any of the
-- tests, so the statement can run again.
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
        SET recurrence_start = CASE WHEN dtstart IS NULL THEN '1900-01-01T00:00:00Z'
                                    ELSE LEAST(recurrence_start, dtstart) END,
            recurrence_until = CASE WHEN dtstart IS NULL OR dtend IS NULL THEN '9999-12-31T23:59:59Z'
                                    ELSE GREATEST(recurrence_until, dtend) END
        WHERE recurrence_start IS NOT NULL
          AND CASE
              WHEN CASE
                  WHEN dtstart IS NULL THEN recurrence_start <> '1900-01-01T00:00:00Z'
                                            OR recurrence_until <> '9999-12-31T23:59:59Z'
                  WHEN dtend IS NULL THEN recurrence_start > dtstart
                                          OR recurrence_until <> '9999-12-31T23:59:59Z'
                  ELSE recurrence_start > dtstart OR recurrence_until < dtend
              END THEN regexp_replace(raw_ical, E'(?:\\r\\n?|\\n)[ \\t]', '', 'g') ~* 'RECURRENCE-ID'
              ELSE FALSE
          END
        RETURNING calendar_id
)
UPDATE calendars
    SET ctag = ctag + 1,
        updated_at = GREATEST(clock_timestamp(), updated_at + interval '1 microsecond')
    WHERE id IN (SELECT calendar_id FROM widened);

ALTER TABLE events ENABLE TRIGGER trg_events_increment_ctag;
ALTER TABLE events ENABLE TRIGGER trg_events_touch_last_modified;
END
$single_instance_bounds$;

UPDATE application SET value = 'v1.3.0' WHERE key = 'version';
