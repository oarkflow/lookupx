# Deployment

Generic deployment options. No cloud-specific scripts are shipped; adapt
to your platform and keep secrets in your platform's secret store.

## Docker

```bash
cp .env.example .env   # set LOOKUPX_SESSION_SECRET (>= 32 chars) and LOOKUPX_API_KEY
chmod 600 .env
docker compose up -d
curl -H "X-API-Key: $LOOKUPX_API_KEY" http://127.0.0.1:8089/v1/indexes
```

The image runs as a non-root user, binds `127.0.0.1:8089` on the host via
compose, and stores indexes in the `lookupx-data` volume. Put a TLS
reverse proxy in front for any non-local access (see `docs/operations.md`).

## systemd (Linux)

```bash
sudo useradd --system --home /opt/lookupx --shell /usr/sbin/nologin lookupx
sudo mkdir -p /opt/lookupx/config /var/lib/lookupx/indexes
sudo cp lookupx /opt/lookupx/                       # release binary
sudo cp -r web /opt/lookupx/web
sudo cp config/lookupx.bcl /opt/lookupx/config/
sudo cp .env.example /opt/lookupx/.env              # then edit secrets
sudo chmod 600 /opt/lookupx/.env
sudo chown -R lookupx:lookupx /opt/lookupx /var/lib/lookupx
sudo cp deploy/systemd/lookupx.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now lookupx
sudo systemctl status lookupx
```

The unit binds loopback only. Terminate TLS at your reverse proxy, set
`LOOKUPX_SESSION_SECURE=true`, `LOOKUPX_SESSION_TRUSTED_PROXIES`, and
`FH_ALLOWED_HOSTS` in `.env` (see `.env.example`).

## Backups

Stop the service (or use the snapshot/persist API) and copy the data
directory (`/var/lib/lookupx` or the Docker volume). Test restores before
you need them; see `docs/operations.md`.
