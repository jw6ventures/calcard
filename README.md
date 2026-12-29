# CalCard

CalCard makes it easy to self-host and share calendars, reminders, and contacts.

## Features

* **Full CalDAV/CardDAV RFC compliance** - Works seamlessly with your devices. Supports iOS, Android, macOS, Windows, and Linux.
* **Self-hosted** - You own your data.
* **Single sign-on (SSO)** - Sign into your existing identity service to access the website and manage your CalCard account.
* **App passwords** - Generate passwords to connect devices to your account.
* **Shared calendars** - Share calendars with other users.
* **First day of the week** - Start the calendar grids on any day of the week from the Settings page.

## Prerequisites

CalCard requires:

* Any OAuth 2.0 compatible identity service. CalCard has been tested to be compatible with:
    - [Authentik](https://goauthentik.io/)
    - [Keycloak](https://www.keycloak.org/)
* A PostgresQL database. If you don't have one, see the install instructions below for your environment.

## Install

* [Docker (Recommended)](#docker-recommended)
* [Kubernetes](#kubernetes)

### Docker (Recommended)

Copy the .env.example file from the root of this repository, rename to .env, and modify the values to match your environment.

| Image | Published from | Notes |
| --- | --- | --- |
| `ghcr.io/jw6ventures/calcard:latest` | Stable release tags (`vX.Y.Z`), and manual workflow runs on `main` | Latest stable release. |
| `ghcr.io/jw6ventures/calcard:beta` | The `develop` branch and pre-release tags (`vX.Y.Z-rcN`, `-betaN`, `-alphaN`) | Pre-release. Moves on every `develop` build. |
| `ghcr.io/jw6ventures/calcard:vX.Y.Z` | That release tag | Pinned release. See the GitHub release for the latest patch version. |
| `ghcr.io/jw6ventures/calcard:vX.Y.Z-rcN` | That pre-release tag (likewise `-betaN`, `-alphaN`) | Pinned pre-release. |

#### Docker Run

```docker run -p 8080:8080 --env-file .env ghcr.io/jw6ventures/calcard:latest```
You'll also need a postgres 16 server:

#### Docker Compose

```
services:
  postgres:
    image: postgres:16
    restart: unless-stopped
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
      POSTGRES_DB: app
    volumes:
      - postgres_data:/var/lib/postgresql/data

  app:
    image: ghcr.io/jw6ventures/calcard:latest
    restart: unless-stopped
    depends_on:
      - postgres
    env_file:
      - .env
    ports:
      - "8081:8080"

volumes:
  postgres_data:
```

### Kubernetes

The Kubernetes Helm chart is published to GHCR as an OCI artifact at `ghcr.io/jw6ventures/calcard-helm`.

1. Create a values file with your configuration. See the [default values](./deploy/helm/calcard/values.yaml).
2. Install or upgrade:

```
helm upgrade --install calcard oci://ghcr.io/jw6ventures/calcard-helm -f values.yaml
```

Notes:
- The ingress host is derived from `app.baseUrl` (APP_BASE_URL) when `ingress.host` is empty.
- `app.baseUrl` is required for the chart to render.
- Postgres is disabled by default. Set `postgres.enabled=true` to deploy Postgres with a 500Mi PVC (see `postgres.persistence.size`).
- When using an existing database secret, set `app.db.existingSecret.name`. The secret must contain `APP_DB_DSN`, `APP_DB_USER`, and `APP_DB_PASSWORD` by default, or the keys configured under `app.db.existingSecret`.
- When using an external database without `app.db.existingSecret.name`, set `app.db.host`.
- Secrets are stored in Kubernetes Secrets (`APP_OAUTH_CLIENT_SECRET`, `APP_SESSION_SECRET`, `APP_DB_DSN`, `APP_DB_USER`, `APP_DB_PASSWORD`) unless the corresponding existing-secret settings are used.
- The app uses the `Recreate` strategy, so expect a short outage on every upgrade while the new pod updates the database and starts.
- `replicaCount` must be `0` or `1`, because every pod updates the database when it starts. Don't scale the Deployment with `kubectl scale` or an autoscaler. Set `0` to stop the app without uninstalling it.
- Database updates must finish within the startup probe's budget, 10 minutes by default (`startupProbe.periodSeconds` × `startupProbe.failureThreshold`). If one runs longer, the pod restarts and never becomes ready. For a large database, raise `startupProbe.failureThreshold` before upgrading. See [Upgrading to 1.2.0](#upgrading-to-120).
- `priorityClassName` schedules the app pods with an existing PriorityClass, making them a later candidate for eviction under node pressure. Leave it empty for the cluster default.

### Linux Installs
A linux binary is published as a github release for each version. You'll need a postgres 16 server.
```
set -a; . ./.env; set +a
./calcard-linux-amd64
```

## Upgrading to 1.3.0
- **Before you upgrade, check the database pool size.** `APP_DB_MAX_OPEN_CONNS=1` (Helm: `app.db.maxOpenConns: 1`) worked in 1.2.x and is now refused: CalCard doesn't start, and the chart doesn't install or upgrade, including with `--reuse-values`. DAV reads must always leave a connection free for sign-in, writes and readiness checks. If yours is `1`, raise it to at least `2` before upgrading; the default is `25`, and `0` means no limit. First check that the new value, plus room for migrations, maintenance and other clients, stays below PostgreSQL's `max_connections`. See [Database connections and request bodies](#database-connections-and-request-bodies).
- **`OPTIONS` with credentials is authenticated.** An `OPTIONS` request to `/dav` that carries an `Authorization` header is now checked like every other DAV request. Credentials that fail -- a wrong password, an unsupported scheme, Digest while it is disabled, or Basic over plain HTTP (see [Basic authentication requires HTTPS](#basic-authentication-requires-https)) -- get `401 Unauthorized`, where 1.2.x answered `204` and ignored them. `OPTIONS` without an `Authorization` header is answered as before. A client that sends credentials during discovery must send valid ones.
- **Very long contact names can make the first start slower.** CalCard keeps a copy of each contact's name for sorting and search, and now stores at most 1,024 bytes of it. If contacts saved by 1.1.9 to 1.2.x have longer names, the first start shortens those copies by rewriting the whole contacts table and rebuilding its indexes. CalCard doesn't serve requests until that finishes, and PostgreSQL needs free disk space about the size of the contacts table and its indexes while it runs. The contacts themselves don't change, and clients don't re-sync them; those contacts are sorted and found by the first 1,024 bytes of their name. If no name is that long, this step is skipped. To check before upgrading, run `SELECT count(*) FROM contacts WHERE octet_length(convert_to(display_name, 'UTF8')) > 1024;`. On Kubernetes, allow for the rewrite in the startup probe's budget (see [Helm](#helm)).
- **New contacts can't use unusual property names.** Every line of a contact saved over CardDAV, through the REST API as a raw vCard, or by an import must now have the form `[group.]name[;params]:value`, where the group and the name use only letters, digits, `-` and `_`. 1.2.x also accepted other lines, such as `X-messaging/aim-All:joe`. Contacts already stored with such a line can still be read, synced, edited in the web UI, and edited over CardDAV by anyone who can read them, as long as the client sends the line back as CalCard served it or removes it. Adding or changing such a line over CardDAV gets `400 Bad Request` (`valid-address-data`), and CalCard logs a warning with the contact and the line's position. The warning also quotes the text before the line's first `:` or `;` when it looks like a property name; on a broken line, that can be a piece of a value. Raw REST writes and imports that contain such a line are refused or skipped even when the stored contact already has it.
- **Invalid DAV bodies are refused.** A `PROPFIND` body must hold exactly one of `DAV:prop`, `DAV:allprop` (with an optional `DAV:include`) or `DAV:propname`; any other is answered `400`. An extended `MKCOL` that sets a property or resource type an address book can't be created with is answered `403` with a `DAV:mkcol-response`, and creates nothing. Earlier versions ignored what they didn't support. An extended `MKCOL` with a `DAV:set` whose `DAV:prop` is empty (`<set><prop/></set>`) is answered `400` and creates nothing, as `PROPPATCH` and `MKCALENDAR` already answer one; 1.2.x created the address book. A client with no properties to set should send `MKCOL` without a body.
- **Lists that mix dates and date-times are refused.** A CalDAV `PUT` of an event, task or journal entry with an `EXDATE` or `RDATE` line that holds both dates and date-times, such as `EXDATE:20260106,20260107T090000Z`, now gets `403 Forbidden` (`valid-calendar-data`) and changes nothing. RFC 5545 gives each such line one value type. 1.2.x accepted these lines when the date-times were in UTC or had no time zone, and already refused them when the line had a `TZID` or `VALUE` parameter. A client should send one line for each type: `EXDATE;VALUE=DATE:20260106` and `EXDATE:20260107T090000Z`. Items already stored with such a line can still be read, synced, copied and moved, but a CalDAV client that sends the line back unchanged is refused too. Saving the item in the web UI or through the REST API splits the line, and so does importing a file that has one. To list these items before upgrading, run `SELECT id, calendar_id, uid FROM events WHERE regexp_replace(raw_ical, '\r?\n[ \t]|[ \t]', '', 'g') ~* '(?n)^(EXDATE|RDATE)([;:].*)?([:,]\d{8},(.*,)?\d{8}T|[:,]\d{8}T\d{6}Z?,(.*,)?\d{8}([,\r]|$))';`.
- **Dead property limits.** 1.2.x didn't limit custom (dead) properties, so a write or copy that worked there can now be answered `507 Insufficient Storage`. A calendar, address book, event or contact stores at most 1,000 custom (dead) properties, each named in at most 1,024 bytes (namespace and local name together), totalling at most 10 MiB of names, values and languages. A `PROPPATCH` or `MKCALENDAR` that would pass a limit changes nothing: the custom properties responsible -- the ones it adds past the count limit, grows past the size limit, or names past the name limit -- are answered `507 Insufficient Storage` and the rest of the request, including a property set to the value it already holds, `424 Failed Dependency` (RFC 4918 §9.2.1). The count and size limits refuse only a write that grows the count or size past them, and removing properties is never refused, so a resource stored past a limit before the upgrade can still be brought back within it. These writes count under `READ COMMITTED` whatever the database's default isolation, so concurrent requests cannot pass a limit together. A `COPY` whose copy would hold properties past a limit -- even a source stored past it before the upgrade -- copies nothing and is answered `507` (RFC 4918 §11.5); a calendar collection `COPY` refused for one of its members answers `207 Multi-Status` naming each such member with `507`. `MOVE` carries a resource's properties as they are. `PROPFIND` and `REPORT` read custom properties at most 256 at a time, charging names as well as values -- for `DAV:propname`, each name as the answer renders it -- against `APP_DAV_MAX_MULTISTATUS_BYTES`, so a resource with very many properties is answered `507` rather than read whole.
- **Property updates are limited to 1,000 properties each.** A `PROPPATCH`, `MKCALENDAR` or extended `MKCOL` that sets or removes more, counting a repeated name every time, is answered `413 Content Too Large` and changes nothing; a client with more to change sends several requests. Set `APP_DAV_MAX_REQUESTED_PROPERTIES` to change the limit.
- **Property languages.** CalCard now keeps the `xml:lang` a client sends with a calendar's or address book's `DAV:displayname`, an address book's description, or a dead property, and returns it with the value; 1.2.x kept only that of a calendar's description. Values stored before the upgrade have no language until a client sets them again. A language must look like a language tag (`de`, `en-GB`, `zh-Hant-TW`) of at most 64 bytes: a `PROPPATCH` or `MKCALENDAR` that sets one of these properties, a calendar's description included, with any other is answered `409 Conflict` for that property, an extended `MKCOL` `403 Forbidden`, and nothing changes. Languages already stored for calendar descriptions are kept and returned as they are.
- **Dead property values.** A `PROPPATCH`, `MKCALENDAR` or extended `MKCOL` is answered `400 Bad Request` when a property value holds a processing instruction or a DOCTYPE, repeats an attribute, or uses a name or namespace declaration that is invalid or reserved in XML; a conforming client could not read such a value back. A value is stored with the namespace declarations it uses, not every one the request made. A request is answered `507 Insufficient Storage`, and changes nothing, when it has more than 256 namespace declarations in scope at once, names something inside a value in a namespace longer than 1,024 bytes, or carries values that come to more than 10 MiB together once written out with their declarations. A value stored before these checks is still answered, without the parts XML does not allow; one that cannot be read at all, or that passes the declaration or namespace limit, is answered as an empty property. A property stored under an invalid name is left out, and can still be removed.
- **Sharing permissions and locks have limits.** One `ACL` request can set at most 1,000 permissions on an item, counting one per person and privilege and ignoring repeats; more get `403 Forbidden` and change nothing. A lock's `owner` text can be at most 2 KiB (`413` otherwise). An item can have at most 8 shared locks at once, and a user about 1,000 locks in total (`507` otherwise). The upgrade removes repeated permissions, which never had any effect, and empties `owner` texts over the limit. The locks themselves stay. A lock on a whole collection shows its `owner` on the collection only, no longer on every item inside it.
- **Moving an event or contact out of a collection needs `read` on it.** A CalDAV/CardDAV `MOVE` of one event or contact into a different calendar or address book, by a user who can't read that item, is now answered `404 Not Found` and changes nothing; 1.2.x moved it, and the user could then read it. Moving a contact to another address book in the web UI follows the same rule. This affects only custom permissions that grant `unbind` or `write` without `read`, or that deny `read` on the item: sharing from the web UI always grants `read` with `write`. Such a user can still delete the item, and rename it within its collection.
- **Calendar names that start or end with a space.** Older versions could store a name like `Team ` with its space. A URL now names such a calendar only when it includes the space. To list them before upgrading, run `SELECT id, user_id, name FROM calendars WHERE name ~ '^\s|\s$';` (and the same on `address_books`), and rename any you find.
- **Days in an event's duration follow the clock.** An event that states its length in days or weeks (`DURATION:P1D`) now ends at the same local time on the later day, even when the clocks change in between, as RFC 5545 defines it; 1.2.x counted every day as 24 hours. A length in hours (`PT24H`) and an event with an end time are read as before. So that searches by date find such events right away, the first start moves the stored end of every finished or limited repeating event that has a duration one day later. The events themselves don't change, and clients don't re-sync them. Running `migrations/v1.3.0.sql` again is safe: it can move those ends later again, never earlier, and saving an event stores its exact end.

## Upgrading to 1.2.0
Read this before upgrading from 1.1.x.

### Before you upgrade
- **Back up your database.** 1.2.0 changes your data, and there's no downgrade. To go back to 1.1.x, restore the backup. Don't start 1.1.x against an upgraded database, because upgrading again won't repair what it writes.
- **Put HTTPS in front of CalCard.** DAV clients can no longer sign in over plain HTTP. See [Basic authentication requires HTTPS](#basic-authentication-requires-https).
- **Check `APP_BASE_URL`.** It must match the public URL your clients use, including the port. If it's wrong behind a proxy, moving, copying and editing locked items can fail.
- **Kubernetes:** see [Helm](#helm) below.

### The first start
The first start updates the database before CalCard starts serving. This takes about 30 seconds per 100,000 events, and longer when events are large.

When it's done, check CalCard's log for lines starting with `PostgreSQL WARNING:`. They list anything the upgrade changed or couldn't fix on its own.

If you run `migrations/v1.2.0.sql` yourself, stop CalCard first.

### Sharing permissions on events and contacts
1.1.x sometimes applied the permissions set on one event or contact to others with a similar name (`X`, `X.ics` and `X.ICS`). 1.2.0 treats each as its own item. The upgrade:
- keeps every deny that applied before;
- removes grants that no longer belong to a single item, and saves them in the `acl_entries_v120_removed` table;
- has clients re-sync the items whose access changed.

If someone lost access they should have, share the item with them again, then drop the table. The upgrade's warnings also list items with unusual names (containing `?`, `#`, `%` escapes, or `.` and `..` segments) for you to look over.

### Events stored in UTC
DAVx5 showed times stored with `TZID=UTC` at the device's local time instead of UTC. The upgrade rewrites these times as plain UTC, and every new save is stored the same way. Clients re-sync the events it changes.

A few unusual events can't be rewritten automatically. The upgrade's warning lists them, and saving one from any client fixes it.

### Basic authentication requires HTTPS
DAV clients and the REST API now use Basic authentication only over HTTPS. Over plain HTTP, such as on localhost or your LAN, clients aren't asked for a password and report a failed login.

CalCard doesn't serve HTTPS itself. Put it behind a reverse proxy, or the Helm chart's ingress (`ingress.tls.enabled`), that:
- terminates TLS;
- sends `X-Forwarded-Proto: https` (nginx: `proxy_set_header X-Forwarded-Proto $scheme;`);
- connects from an address listed in `APP_TRUSTED_PROXIES`.

Once the proxy is set up, existing app passwords work again. There's no need to replace them.

If you must keep plain HTTP, set `APP_DAV_INSECURE_BASIC_ENABLED=true` (Helm: `app.dav.insecureBasicEnabled`). This isn't recommended: app passwords and all your data cross the network unencrypted, and CalCard logs a warning on every start.

### Helm
- **Large databases:** the first start must finish within the startup probe budget. Above about 400,000 events (200,000 if your events are large), set `startupProbe.failureThreshold` to `180` (30 minutes) before upgrading.
- **The Service must be `ClusterIP` when the ingress is on.** The chart refuses to render otherwise, because a NodePort or LoadBalancer beside the ingress would expose plain HTTP. Set `service.type: ClusterIP`, or turn off `ingress.enabled` and terminate TLS yourself.
- **Releases first installed with Helm 4** fail to upgrade with `spec.strategy.rollingUpdate: Forbidden`. Run this one upgrade with `--server-side=false`. Later upgrades need no flag.
  ```
  helm upgrade calcard oci://ghcr.io/jw6ventures/calcard-helm --reuse-values --server-side=false
  ```

### Other changes
- **Locks apply everywhere.** When a CalDAV or CardDAV client locks an event, contact, calendar or address book, the web UI and REST API can't change it until the lock is released. The REST API answers `423 Locked`, and imports skip locked items. Owners can still unshare people, and people can still leave a shared calendar or address book, whatever is locked.
- **No more lost edits.** The web UI saves an event only if nobody changed it since you opened it. Reload any page left open during the upgrade before saving. The REST API applies `If-Match` in the same step as the write.
- **Long UIDs.** A UID longer than 1,024 bytes is refused. Older events with a longer UID can still be deleted, copied and moved, but not edited in the web UI or REST API.
- **Floating times.** The web calendar shows events with no time zone at their written time, wherever you are, and keeps them that way when you edit them. Editing a series you organize increments its `SEQUENCE`, so attendees' clients pick up the change.
- **Daylight saving.** An occurrence in the hour skipped when clocks spring forward moves later: `02:30` becomes `03:30`. 1.1.x moved it earlier.
- **Week-numbered rules.** Yearly rules with `BYWEEKNO` follow ISO week numbering, so around New Year they may differ from other calendar software.
- **Slow searches stop.** A calendar search (REPORT) stops after `APP_DAV_REPORT_TIMEOUT`, 10 seconds by default. A calendar with very heavy recurring events may get partial results, and the web UI marks the series it couldn't list in full.
- **PROPFIND without `Depth`** is treated as `Depth: infinity`, as RFC 4918 requires. 1.1.x treated it as `Depth: 1`. Set `APP_DAV_PROPFIND_INFINITY_ENABLED=false` to refuse these requests.

## Configuration
Environment variables:
| Name | Required | Notes |
| --- | --- | --- |
| `APP_LISTEN_ADDR` | false | (Default `:8080`) Bind address|
| `APP_BASE_URL` | false | (Default: `http://localhost:8080`) The URL that users will access for example: `https://calcard.example.com` |
| `APP_COMMUNITY_URL` | false | (Default: `https://github.com/jw6ventures/calcard/issues`) Link used by the "Reach out to the community" buttons on the Help page and welcome tour |
| `APP_DB_DSN` | true | PostgreSQL DSN (ex. `postgres://postgres:postgres@postgres:5432/app?sslmode=disable` ). Required unless you provide `APP_DB_HOST`, `APP_DB_NAME`, `APP_DB_USER`, and `APP_DB_PASSWORD`. CalCard connects with lib/pq's `binary_parameters=yes`, which sends each statement in one round trip instead of two, unless the DSN sets `binary_parameters` itself. |
| `APP_DB_HOST` | true | Required when not providing `APP_DB_DSN`. |
| `APP_DB_NAME` | true | Required when not providing `APP_DB_DSN`. |
| `APP_DB_USER` | true | Required when not providing `APP_DB_DSN`. |
| `APP_DB_PASSWORD` | true | Required when not providing `APP_DB_DSN`. |
| `APP_DB_PORT` | false | (Default `5432`) Used when not providing `APP_DB_DSN`. |
| `APP_DB_SSLMODE` | false | (Default `disable`) Used when not providing `APP_DB_DSN`. |
| `APP_DB_MAX_OPEN_CONNS` | false | (Default `25`) Maximum number of open database connections. `0` means no limit; `1` is refused, since DAV reads must always leave a connection free. See [Database connections and request bodies](#database-connections-and-request-bodies). |
| `APP_DB_MAX_READ_SNAPSHOT_CONNS` | false | (Default: `APP_DB_MAX_OPEN_CONNS` less a fifth of it, at least one, so `20` of the default `25`; `20` when `APP_DB_MAX_OPEN_CONNS` is `0`) How many connections DAV reads may hold at once. Must be a positive integer below `APP_DB_MAX_OPEN_CONNS`, so the remaining connections always stay free for sign-in, writes, the web UI and API, and readiness checks. A DAV read past the cap waits for one to finish; see [Database connections and request bodies](#database-connections-and-request-bodies). |
| `APP_DB_MAX_IDLE_CONNS` | false | (Default `10`) Maximum number of idle database connections kept in the pool. |
| `APP_DB_CONN_MAX_LIFETIME` | false | (Default `30m`) Maximum lifetime of a database connection before it is recycled (Go duration, ex. `30m`). |
| `APP_DB_CONNECT_TIMEOUT` | false | (Default `5s`; Go duration, rounded up to whole seconds) How long opening a database connection may take, added to the DSN as `connect_timeout` unless the DSN or `PGCONNECT_TIMEOUT` already sets one. `0` leaves connections unbounded, so a hung database holds every new connection for as long as it stays hung. |
| `APP_OAUTH_CLIENT_ID` | true | Provided from IDP |
| `APP_OAUTH_CLIENT_SECRET` | true | Provided from IDP |
| `APP_OAUTH_ISSUER_URL` | one of two | Provided from IDP. Used if `APP_OAUTH_DISCOVERY_URL` is not set. |
| `APP_OAUTH_DISCOVERY_URL` | one of two | Provided from IDP. Overrides `APP_OAUTH_ISSUER_URL` when set. |
| `APP_OAUTH_REDIRECT_PATH` | false | (Default `/auth/callback`) OAuth callback path, appended to `APP_BASE_URL`. Must match the redirect URI registered with the IDP. Must be a clean absolute path that no other CalCard route uses (not `/`, and not under `/auth`, `/dav`, `/api`, `/calendars` and so on); startup fails otherwise. |
| `APP_SESSION_SECRET` | true | Must be at least 32 characters long (ex. openssl rand -base64 32) |
| `APP_TRUSTED_PROXIES` | false | Comma-separated IPs/CIDRs of the reverse proxies that connect to CalCard directly. See [Running behind a reverse proxy](#running-behind-a-reverse-proxy). If none are specified, CalCard trusts all proxies - Not recommended for public environments |
| `APP_HTTP_READ_TIMEOUT` | false | (Default `15s`) Maximum duration for reading an entire request, including the body (Go duration). |
| `APP_HTTP_WRITE_TIMEOUT` | false | (Default `15s`) Maximum duration before timing out writes of the response (Go duration). A request's work, its database statements included, is canceled once it has run this long, since its response can no longer be written. A DAV read stops waiting to be admitted, and its database reads end, a tenth of this earlier (at least `1s`, at most half of it), so the `503` or error that answers it can still be written. |
| `APP_HTTP_IDLE_TIMEOUT` | false | (Default `60s`) Maximum time to wait for the next request on a keep-alive connection (Go duration). |
| `APP_TRAFFIC_CAPTURE_FILE` | false | Enables diagnostic request capture when set to a JSONL file path. Captures method, path, headers, request body (up to 10 MiB), client IP, timing offset, and response status. Capture records the body bytes the server itself reads: a DAV request's body as the DAV server admitted and read it (its bytes stay counted against `APP_DAV_MAX_BUFFERED_BODY_BYTES` until its record is encoded), and for other routes what the handler read. A body with a declared `Content-Length` that the handler left unread, such as one sent with a request refused `401`, is read afterwards only as far as the HTTP server reads it anyway before answering: less than 256 KiB of it left, over HTTP/1.1, when the connection stays open and the client is not waiting for `100 Continue`, and at most 16 MiB of such bodies at once. A body still unread, such as one the DAV server refused before reading it, or a chunked one, is recorded with `body_unread: true` and what was read of it; such a record cannot be replayed as the request the client sent. Basic credentials are replaced with `${CALCARD_DAV_BASIC_AUTH}` and cookies/tokens are redacted, but calendar, contact, and other body data remains sensitive. The file is appended with `0600` permissions; move or remove it before starting a distinct capture session. |
| `APP_PPROF_ENABLED` | false | (Default `false`) Exposes `net/http/pprof` profiling on a dedicated debug listener (`APP_PPROF_ADDR`). The endpoints leak runtime internals and can be used to DoS the process - keep the listener on loopback and reach it via an SSH tunnel. |
| `APP_PPROF_ADDR` | false | (Default `127.0.0.1:6060`) Bind address for the pprof debug listener when `APP_PPROF_ENABLED` is true. Keep on loopback. |
| `APP_PROMETHEUS_ENDPOINT_ENABLED` | false | (Default `false`) Serves Prometheus metrics at `/metrics` on the main listener. |
| `LOG_LEVEL` | false | (Default `Info`) Minimum log level: `Trace`, `Debug`, `Info`, `Warn`, `Error`, or `Fatal`. Case-sensitive; any other value falls back to `Info`. |

Boolean variables accept `1`/`true`/`yes`/`on` and `0`/`false`/`no`/`off`.

### Running behind a reverse proxy
A request from a peer listed in `APP_TRUSTED_PROXIES` is attributed to the rightmost `X-Forwarded-For` hop that no listed proxy wrote. Rate limiting, the address recorded for a session and the traffic capture all use that address. A request from any other peer is attributed to the peer, and its forwarded headers are ignored. Each trusted proxy must:
- Append the address it received the request from to `X-Forwarded-For`. nginx does this with `proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;`, HAProxy with `option forwardfor`, and Traefik and Caddy by default. A proxy that passes the client's `X-Forwarded-For` through without appending lets the client choose its address, as does nginx's `proxy_set_header X-Real-IP $remote_addr;` on its own.
- Overwrite or strip `X-Real-IP` and `True-Client-IP` from clients. CalCard reads `X-Real-IP` only when a request carries no `X-Forwarded-For` hop, so a proxy that writes neither header passes the client's own claim through. CalCard does not read `True-Client-IP`.

A hop CalCard cannot read as an IP address, with or without a port, ends the walk: the request is attributed to the nearest trusted proxy, such as nginx writing `unix:` for a client on a socket. With `APP_TRUSTED_PROXIES` empty, every peer is trusted and the leftmost `X-Forwarded-For` entry, which any client can write, is used.

CalDAV/CardDAV resource limits. Each bounds the work one request can provoke; a request past a limit is refused rather than answered with a partial result. Integer limits must be non-negative, and `0` turns that limit off.
| Name | Required | Notes |
| --- | --- | --- |
| `APP_DAV_PROPFIND_INFINITY_ENABLED` | false | (Default `true`) Allow `Depth: infinity` PROPFIND. Disable where deep listings are a DoS concern. |
| `APP_DAV_DIGEST_ENABLED` | false | (Default `false`) Offer and accept HTTP Digest on `/dav` and `/api`. See [Connecting a CalDAV/CardDAV client](#connecting-a-caldavcarddav-client). |
| `APP_DAV_INSECURE_BASIC_ENABLED` | false | (Default `false`) Accept HTTP Basic on `/dav` and `/api` over plain HTTP. Not recommended: app passwords and all data cross the network unencrypted, and CalCard logs a warning on every start. See [Basic authentication requires HTTPS](#basic-authentication-requires-https). |
| `APP_DAV_MAX_MULTISTATUS_RESPONSES` | false | (Default `10000`) `DAV:response` elements one multistatus may carry. |
| `APP_DAV_MAX_MULTISTATUS_BYTES` | false | (Default `67108864`) Encoded size of one multistatus response. |
| `APP_DAV_MAX_FILTER_ELEMENTS` | false | (Default `100`) Elements one `CALDAV:filter` or `CARDDAV:filter` may carry. |
| `APP_DAV_MAX_CARDDAV_QUERY_BYTES` | false | (Default `65536`) Combined serialized `CARDDAV:filter` and `CARDDAV:address-data` bytes per REPORT. |
| `APP_DAV_MAX_ADDRESS_DATA_PROPERTIES` | false | (Default `100`) `CARDDAV:address-data` property selectors per REPORT. |
| `APP_DAV_MAX_REQUESTED_PROPERTIES` | false | (Default `1000`) Distinct property names the `DAV:prop` selectors of one PROPFIND or REPORT may request (the names in a PROPFIND's `DAV:include` and the `DAV:property` elements of `DAV:expand-property` count too). A PROPFIND past it is refused with 413, a REPORT with 400. It also limits the properties one PROPPATCH, MKCALENDAR or extended MKCOL may set or remove, where a repeated name counts every time; past it the request is refused with 413 and changes nothing. |
| `APP_DAV_MAX_REPORT_ELEMENT_DEPTH` | false | (Default `20`) Element nesting one REPORT body may reach. |
| `APP_DAV_MAX_MULTIGET_HREFS` | false | (Default `5000`) `DAV:href` elements one calendar-multiget may carry. |
| `APP_DAV_MAX_REPORT_CANDIDATE_ROWS` | false | (Default `50000`) Stored resources one report will read and parse while looking for matches. |
| `APP_DAV_SYNC_HISTORY_RETENTION` | false | (Default `2160h`, 90 days; Go duration) How far back sync deletion history is kept. A sync token older than this is refused with `DAV:valid-sync-token` and the client re-syncs in full. `0` prunes nothing. Widening it re-admits tokens whose deletions were already pruned, so widen only when no client holds a token older than the previous window. |
| `APP_DAV_REPORT_TIMEOUT` | false | (Default `10s`; Go duration) How long one REPORT may run before it is stopped and refused. Keep it below `APP_HTTP_WRITE_TIMEOUT`. `0` turns it off. |
| `APP_DAV_MAX_BUFFERED_BODY_BYTES` | false | (Default `67108864`, 64 MiB) Request-body bytes authenticated DAV requests, reads and writes alike, may reserve for their bodies at once. A request reserves the buffer its body is read into before reading it -- its declared `Content-Length`, or for a chunked body 64 KiB and, once it outgrows that, the full 10 MiB -- and keeps it until its handler returns. A body of declared length, or a chunked one for its first 64 KiB, waits for room until its deadline and is then answered `503` with `Retry-After`, none of it read. A chunked body that outgrows its first 64 KiB never waits for more while holding them, which could leave it and a request queued for that same room waiting on each other: when the rest is not free at once it is answered `503` then, its first 64 KiB and the byte past them read. While a chunked body moves from its 64 KiB buffer to the larger one both are briefly in memory, though only the larger is counted. An empty body holds nothing. Must be at least `10485760`, the 10 MiB one request body may reach; `0` is refused rather than turning the limit off. |

Rate limits. Each client IP (see [Running behind a reverse proxy](#running-behind-a-reverse-proxy)) gets a token bucket that refills at the given rate and holds up to the burst. A request over the limit gets `429 Too Many Requests`. Rates may be fractional (ex. `2.5`). A rate of `0` turns that limiter off; bursts must be at least `1`.
| Name | Required | Notes |
| --- | --- | --- |
| `APP_RATE_LIMIT_AUTH_RPS` | false | (Default `5`) Requests per second, per client IP, to `/auth/login` and the OAuth callback. |
| `APP_RATE_LIMIT_AUTH_BURST` | false | (Default `10`) Requests a client IP may make at once to those endpoints. |
| `APP_RATE_LIMIT_DAV_RPS` | false | (Default `20`) Requests per second, per client IP, to `/dav` and `/api`. |
| `APP_RATE_LIMIT_DAV_BURST` | false | (Default `100`) Requests a client IP may make at once to `/dav` and `/api`. Sync clients send many requests at once, so keep this generous. |

### Database connections and request bodies
CalCard logs these limits, and the rate limits, at startup.
- **Database connections.** CalCard opens up to `APP_DB_MAX_OPEN_CONNS` connections. That number, plus room for migrations, maintenance and any other clients, must stay below PostgreSQL's `max_connections` (`100` by default). Past it, PostgreSQL refuses new connections with `too many connections` and requests fail. Lower `APP_DB_MAX_OPEN_CONNS`, raise `max_connections`, or put a connection pooler such as PgBouncer in front of PostgreSQL.
- **One connection per DAV read.** Every DAV read request (`GET`, `HEAD`, `PROPFIND`, `REPORT`, `OPTIONS`) reads inside one read-only `REPEATABLE READ` transaction, so its access checks and the data they admit come from the same state even while another client moves a resource or changes an ACL. The transaction holds a connection only while the request reads the database. CalCard reads the request body into memory (at most 10 MiB) before it opens the transaction, and ends the transaction before it writes the first byte of the final response, so a client that sends its body or reads its answer slowly holds no connection while it does. At most `APP_DB_MAX_READ_SNAPSHOT_CONNS` reads hold a connection at once. The next read waits for one to finish, for as long as its deadline allows: `APP_DAV_REPORT_TIMEOUT` for a `REPORT`, which counts the wait, and for every read a tenth of `APP_HTTP_WRITE_TIMEOUT` (at least `1s`, at most half of it) short of that timeout, which leaves time to write the refusal. A read still waiting at its deadline is answered `503 Service Unavailable` with `Retry-After`. Size the cap for your clients' peak concurrent DAV requests, which a sync client can fill with a burst up to `APP_RATE_LIMIT_DAV_BURST`. `APP_HTTP_WRITE_TIMEOUT` must be a positive duration; `0` is refused at start. A pooler such as PgBouncer works in session or transaction pooling mode, since each read is a single transaction.
- **Bounded request bodies.** Every authenticated DAV request that sends a body, read or write (`PROPFIND`, `REPORT`, `PUT`, `PROPPATCH`, `MKCOL`, `MKCALENDAR`, `LOCK`, `ACL`, and extension routes), reserves room for its body from `APP_DAV_MAX_BUFFERED_BODY_BYTES` and then reads it, at most 10 MiB, into one buffer, which it keeps until its handler returns; a body with a declared `Content-Length` reserves just that, so a few-kilobyte `PROPFIND` holds only its few kilobytes, while a chunked one reserves at least 64 KiB. A read, or a request to an extension route, does so before it is handled, and reads an HTTP/2 stream declared empty but left open to its end then too. A built-in write does so when its handler first reads its body. A `PUT` or `PROPPATCH` reads it only once its privilege check passes, and a `PROPPATCH` also its lock check, so a client that may not write is refused before it is asked (`100 Continue`) to send its body; a `PROPPATCH` of the read-only birthday calendar reads its body first, to name the properties it refuses, and a `PUT` that creates a member meets its collection's lock only after reading it. The wait for room and the body's arrival share the deadline above: a request still waiting for room at that deadline is answered `503` with `Retry-After`, and a client whose body has not arrived by then `408 Request Timeout`, freeing what it reserved. The body's arrival is also bounded by `APP_HTTP_READ_TIMEOUT`, counted over HTTP/1.1 from the start of the request's headers and over HTTP/2 from the start of its stream, whichever comes first; the wait for room is not, and ends only at the deadline above. The built-in methods refuse a body declared over 10 MiB unread: `413`, except that a calendar `PUT` gets CalDAV's `max-resource-size` error with `403`, and an address-book `PUT` CardDAV's with `413`. An extension route is handed such a body as one whose read fails with `*http.MaxBytesError`, and answers it as it sees fit. A `GET`, `HEAD`, `OPTIONS`, `DELETE`, `COPY`, `MOVE` or `UNLOCK` that sends a body is refused `415` without its body being read (beyond the first byte of a chunked one over HTTP/1.1; none when the client waits for `100 Continue`, nor over HTTP/2); one whose chunked body fails before its first byte is refused as any body that cannot be read is, `408` when it did not arrive in time and `400` when its framing was broken; and one whose chunked body turns out empty is served without waiting for room. An extension route that serves one of these methods decides for itself. Over HTTP/1.1 each such refusal closes the connection, so it is sent at once even to a client still withholding its body.


## Connecting a CalDAV/CardDAV client
- Sign in to the web UI
- Create an app password at `/app-passwords`. You can revoke it at any time.
- Start service discovery from the DAV root at `<base-url>/dav` (recommended) or from the collection homes at `/dav/calendars/` and `/dav/addressbooks/`. Calendar collections live at `/dav/calendars/<calendar-id>/` (numeric IDs are visible in the web UI and PROPFIND responses).
- Sign in with your **primary email address** as the username and the **App Password** as the password. Other identifiers (display names, OAuth subject, etc.) are not accepted.
- Clients use HTTP Basic over HTTPS. Behind a reverse proxy, send `X-Forwarded-Proto: https` and list the proxy in `APP_TRUSTED_PROXIES`. See [Basic authentication requires HTTPS](#basic-authentication-requires-https).

### Digest authentication
HTTP Digest (SHA-256 or MD5) is off by default. Turn it on with `APP_DAV_DIGEST_ENABLED=true`.
- Digest needs a password-equivalent secret for each app password. CalCard stores it encrypted with a key from `APP_SESSION_SECRET`, so anyone with both your database and your configuration can recover it. With Digest off, CalCard stores only bcrypt hashes and clears any Digest secrets left from earlier runs.
- New app passwords work with Digest right away. Existing ones catch up the next time they sign in with Basic. `/app-passwords` shows each as **Digest ready** or **Basic only**. Where Basic isn't allowed, create new passwords instead.
- Some clients always choose Digest when it's offered and won't fall back to Basic, so a **Basic only** password won't work for them. Create a new password for those clients, or sign in once with the old one from a client that uses Basic.
- Keep `APP_SESSION_SECRET` the same across restarts. If it changes, every password goes back to **Basic only** until it signs in with Basic again.

## Health probes
- Liveness: `GET /healthz` returns immediately when the HTTP server is running, without touching dependencies.
- Readiness: `GET /readyz` checks connectivity to critical dependencies and returns `503 Service Unavailable` until they are reachable. It answers within 2 seconds, so a database that has stopped responding reads as unready rather than as a probe timeout.

## License

CalCard is licensed using the GNU Affero General Public License (AGPL).
