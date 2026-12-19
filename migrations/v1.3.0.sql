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

UPDATE application SET value = 'v1.3.0' WHERE key = 'version';
