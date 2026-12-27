#!/usr/bin/env bash
# How long a replica waits when another holds the startup lock. Takes 2 minutes.
. "$(dirname "$0")/standalone-lib.sh"
go build -o "$work/calcard" ./cmd/server
# The library's default lock key, as the replicas log it.
docker exec "$pg" psql -q -U postgres -c 'SELECT pg_advisory_lock(2987524970420776615)' -c 'SELECT pg_sleep(170)' >/dev/null 2>&1 &
sleep 2
began=$(date +%s)
# The identity provider is never reached: the lock comes first.
# shellcheck disable=SC2059
APP_DB_DSN="$(printf "$DSN" postgres)" APP_OAUTH_CLIENT_ID=x APP_OAUTH_CLIENT_SECRET=x APP_OAUTH_ISSUER_URL=http://127.0.0.1:1 \
  APP_SESSION_SECRET=this-is-a-very-long-session-secret-32chars APP_LISTEN_ADDR=127.0.0.1:0 \
  timeout 165 "$work/calcard" 2>&1 | sed 's/\x1b\[[0-9;]*m//g' | grep -aE 'Waiting|timed out|listening' || true
echo "stopped after $(($(date +%s) - began))s"
