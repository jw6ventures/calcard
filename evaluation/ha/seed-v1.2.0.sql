-- Representative v1.2.0 data: enough rows for v1.3.0's rewrites and index
-- builds to take seconds. :events and :contacts set the size.
INSERT INTO users (oauth_subject, primary_email, full_name) VALUES ('ha-tester', 'dav-tester@example.test', 'DAV Tester');
INSERT INTO calendars (user_id, name) SELECT 1, 'cal' || g FROM generate_series(1, 10) g;
INSERT INTO address_books (user_id, name) SELECT 1, 'book' || g FROM generate_series(1, 10) g;
SET session_replication_role = replica; -- bulk load without the per-row triggers
INSERT INTO events (calendar_id, uid, resource_name, raw_ical, etag, summary, dtstart, dtend, recurrence_start, recurrence_until)
SELECT 1 + g % 10, 'e' || g, 'e' || g,
  E'BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//x//EN\r\nBEGIN:VEVENT\r\nUID:e' || g || E'\r\nDTSTAMP:20250101T000000Z\r\nDTSTART:20250110T100000Z\r\nDTEND:20250110T110000Z\r\nSUMMARY:s' || g ||
  CASE WHEN g % 5 = 0 THEN E'\r\nRRULE:FREQ=WEEKLY;COUNT=10' ELSE '' END || E'\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n',
  md5(g::text), 's' || g, '2025-01-10T10:00:00Z', '2025-01-10T11:00:00Z', '2025-01-10T10:00:00Z', '2025-01-10T11:00:00Z'
FROM generate_series(1, :events) g;
INSERT INTO contacts (address_book_id, uid, resource_name, raw_vcard, etag, display_name)
SELECT 1 + g % 10, 'c' || g, 'c' || g,
  E'BEGIN:VCARD\r\nVERSION:3.0\r\nUID:c' || g || E'\r\nFN:Name ' || g || E'\r\nN:Name;;;;\r\nEND:VCARD\r\n',
  md5(g::text), 'Name ' || g || CASE WHEN g % 1000 = 0 THEN repeat(' x' || md5(g::text), 60) ELSE '' END
FROM generate_series(1, :contacts) g;
SET session_replication_role = origin;
ANALYZE;
