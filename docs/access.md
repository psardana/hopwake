# Sign-in and access

Nothing in Hopwake is open by default. People sign in through an OpenID
Connect provider; machines (taps, hooks, scripts) send a token. An access
file says who may do what in each project. The journey service does not
start without one.

## The access file

```yaml
projects:
  azure-iothub:                       # the tenant name of a rules file
    viewers:  [group:hopwake-viewers, user:owner@example.org]
    watchers: [user:owner@example.org]
tokens:                               # machine tokens, kept only as SHA-256
  - {name: tap-azure, projects: [azure-iothub], roles: [writer, tap], sha256: "<64 hex digits>"}
  - {name: checks, projects: [azure-iothub], roles: [viewer, watcher], sha256: "<64 hex digits>"}
```

| Role | May |
| --- | --- |
| `viewer` | Read the journey view and every read API of the project |
| `watcher` | Also turn payload capture on and off for a device (a watcher is a viewer too) |
| `tap` | Read the watch list and the alias pairs (taps and hooks) |
| `writer` | Send hop events and spans (the collector and ingest check it; see ADR 0032) |

- People are named `user:<value>` by the claim the provider names them with
  (`HOPWAKE_OIDC_USER_CLAIM`, by default `email`, which must be verified), or
  `group:<name>` when the provider sends groups (`HOPWAKE_OIDC_GROUPS_CLAIM`,
  by default `groups`).
- A person or token with no role in a project is refused (`403`); a request
  with neither a session nor a token is asked to sign in (`401`).
- Make a token with `openssl rand -base64 32`, and keep its SHA-256 in the
  file: `printf %s "$TOKEN" | shasum -a 256`. Give each sender its own, in one
  project; during a rotation two may be valid.
- A watch records who turned it on from the session or the token's name.

## Several projects in one journey service

A projects file lists each project's rules and fleet; each project's name is
its rules file's tenant:

```yaml
projects:
  - {name: azure-iothub, rules: azure/rules.yaml, fleet: azure/fleet.txt}
  - {name: energy-storage, rules: ems/rules.yaml, fleet: ems/fleet.txt}
```

Start the journey service with `JOURNEY_PROJECTS=<the file>` (`-projects`).
Each project is served under `/p/<name>/`: its view, and its API at
`/p/<name>/api/...`. The root lists the projects a person may see (or goes
straight to the only one), and the view's header switches between them.
`/api/projects` lists them for a token or session. Point each project's tap
and hooks at its base: `TAP_CONTROL=http://journey:8090/p/<name>`,
`HOPWAKE_API=http://journey:8090/p/<name>`; scripts take `API` the same way.
Every query is scoped to the project's tenant, and a token or person without
a role in a project is refused there. Without a projects file the service
has one project, from `JOURNEY_RULES`, served at the root as well.

## Sign-in settings

| Setting | Meaning |
| --- | --- |
| `HOPWAKE_ACCESS` | The access file (required) |
| `HOPWAKE_OIDC_ISSUER` | The provider's issuer URL; without it, only machine tokens work |
| `HOPWAKE_OIDC_CLIENT_ID`, `HOPWAKE_OIDC_CLIENT_SECRET` | This service's client at the provider |
| `HOPWAKE_PUBLIC_URL` | Where browsers reach the journey service; the provider must allow `<it>/auth/callback` as a redirect URI |
| `HOPWAKE_SESSION_KEY` | 32 random bytes, base64 (`openssl rand -base64 32`): seals the session cookie |
| `HOPWAKE_OIDC_USER_CLAIM` | The claim that names a person (default `email`) |
| `HOPWAKE_OIDC_GROUPS_CLAIM` | The claim with groups (default `groups`) |
| `HOPWAKE_OIDC_SCOPES` | Extra scopes besides `openid email profile` |
| `HOPWAKE_OIDC_BACKCHANNEL` | Another base URL for the issuer, for the service's own calls, when it cannot reach the issuer the way browsers do |

Sign-in uses the authorization code flow with PKCE. A session lasts 8 hours;
the cookie is `HttpOnly`, `SameSite=Lax`, and `Secure` when the public URL is
`https://`. A change (starting or stopping a watch) made with a session must
come from the journey view's own origin.

### Google

1. In a Google Cloud project, create an OAuth client of type *Web
   application* (APIs & Services, Credentials).
2. Add the authorized redirect URI `https://<public address>/auth/callback`.
3. Set `HOPWAKE_OIDC_ISSUER=https://accounts.google.com`, the client's ID and
   secret, and name people in the access file by their Google e-mail
   (`user:you@example.com`, a Gmail or a Workspace address). Google sends no groups.

### Other providers

Entra ID, Cognito, Keycloak, Auth0 and Dex work the same way: an issuer, a
client with the redirect URI, and the e-mail (or another claim) the access
file names people by.

## Machines

| Sender | Setting | Used for |
| --- | --- | --- |
| Tap | `TAP_TOKEN` | The watch list and aliases (`tap` role) |
| Hooks | `HOPWAKE_TOKEN` | Marks to the collector (`writer`) and alias look-ups (`tap`) |
| Scripts | `HOPWAKE_CHECKS_TOKEN` | The journey API (`viewer`, `watcher`) |
| Ingest | `INGEST_TOKEN` | Hop events to the collector (`writer`) |
| Services that trace | `OTEL_EXPORTER_OTLP_HEADERS=Authorization=Bearer%20<token>` | Spans to the ingest (`writer`) |

The tap sends its token to the collector too. The collector checks every
sender's token with its stock `bearertokenauth` extension; the ingest checks
that the token holds `writer` in its rules file's project. A deployment with
several projects gives the collector one receiver per project, which sets
`hopwake.tenant` to that project, so a token cannot write into another
(`deploy/collector.projects.example.yaml`).

## ClickHouse

ClickHouse is never published beyond the deployment (locally only on
`127.0.0.1`). `deploy/clickhouse-init.sh` creates two users: the collector's
(`hopwake_collector`), which may create and write its span tables and read
nothing else, and the journey service's (`hopwake_journey`), which owns the
`hopwake` database. Their passwords come from `CLICKHOUSE_COLLECTOR_PASSWORD`
and `CLICKHOUSE_JOURNEY_PASSWORD`; the admin user is for setting them up.

## Locally

`deploy/compose.yaml` runs Dex, a small OpenID Connect provider, beside
Hopwake, with test users, and mounts `deploy/access.dev.yaml`. Open
http://localhost:8090 and sign in as `owner@hopwake.test` (password
`hopwake-owner`, viewer and watcher) or `viewer@hopwake.test`
(`hopwake-viewer`, viewer only). The tap and the scripts use the test tokens
`hopwake-dev-tap` and `hopwake-dev-checks`. These are throwaway values for one
machine; never use the test file or the test session key anywhere else.
