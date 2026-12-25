# Security Policy

## Supported versions

LookupX is pre-1.0. Security fixes are applied to the latest release and to
`main`. Older 0.x releases are not maintained.

| Version | Supported |
|---|---|
| latest 0.x | yes |
| older | no |

## Reporting a vulnerability

Please do **not** open a public issue for security problems. Use GitHub's
private vulnerability reporting ("Report a vulnerability" under the Security
tab of the repository), or contact the maintainers through the repository's
listed contact channel. Include:

- affected version/commit and deployment shape (embedded library vs server),
- reproduction steps or a proof of concept,
- impact you believe it has (data exposure, auth bypass, DoS, …).

You should receive an acknowledgement within a few days. Please allow time
for a fix and coordinated disclosure before publishing details.

## Deployment guidance

- The server requires `LOOKUPX_SESSION_SECRET` (≥32 chars). Keep `.env` at
  mode `0600`; it is git-ignored — never commit it or any `*.pem`/`*.key`.
- Bind loopback (`127.0.0.1:8089`) and put a TLS reverse proxy in front for
  any non-local access. Set `LOOKUPX_SESSION_SECURE=true`, list the proxy in
  `LOOKUPX_SESSION_TRUSTED_PROXIES`, and set `FH_ALLOWED_HOSTS`.
- Datasource DSNs come from the environment only. There is no built-in
  fallback credential. Give datasource users read-only (`SELECT`) access.
- API keys are stored hashed and shown once at creation/rotation. Prefer
  managed keys with scopes, expiry, and IP allowlists over a static key.
- Treat index data directories as sensitive: they contain your documents.
