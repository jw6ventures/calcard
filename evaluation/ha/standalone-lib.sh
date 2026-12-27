# For the checks that need PostgreSQL but no cluster. DOCKER_ADDRESS is the
# docker host when it is not this machine.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
work="$(mktemp -d)"
pg="$(docker run -d --rm --tmpfs /var/lib/postgresql/data -p 5432 -e POSTGRES_PASSWORD=probe postgres:16)"
trap 'docker rm -f "$pg" >/dev/null; rm -rf "$work"' EXIT
until docker exec "$pg" pg_isready -q -h 127.0.0.1 -U postgres; do sleep 0.3; done
port="$(docker port "$pg" 5432/tcp | head -1 | sed 's/.*://')"
DSN="postgres://postgres:probe@${DOCKER_ADDRESS:-127.0.0.1}:$port/%s?sslmode=disable"
