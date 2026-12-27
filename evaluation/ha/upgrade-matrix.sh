#!/usr/bin/env bash
# Which released schemas can v1.1.0 upgrade, with the migration files as they
# are, if the library accepted a "v" on a file's own version, and with the
# line that writes the version removed?
. "$(dirname "$0")/standalone-lib.sh"
mkdir "$work/schemas" "$work/as-is" "$work/v-accepted" "$work/lines-removed"
for tag in v1.0.5 v1.0.10 v1.1.0 v1.1.2 v1.1.5 v1.1.7 v1.1.8 v1.1.9 v1.2.0; do
  git show "$tag:db.sql" > "$work/schemas/$tag.sql"
done
cp migrations/*.sql "$work/as-is/"
for file in migrations/*.sql; do
  name="$(basename "$file")"
  # Simulated by dropping the "v" where a file writes its own version.
  # v1.1.3.sql writes v1.0.13, so it stays as it is.
  own="${name%.sql}"
  sed "s/^UPDATE application SET value = '$own'/UPDATE application SET value = '${own#v}'/" "$file" > "$work/v-accepted/$name"
  sed -E "/^UPDATE application SET value = .* WHERE key = 'version';$/d" "$file" > "$work/lines-removed/$name"
done
go run ./evaluation/ha/upgradeprobe "$DSN" "$work/schemas" "$work/as-is" "$work/v-accepted" "$work/lines-removed"
