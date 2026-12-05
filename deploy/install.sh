#!/bin/bash
# Runs ON the EC2 instance via SSM RunCommand. Idempotent.
set -euo pipefail

BUCKET="$1"
PREFIX="lookupx"
APP_DIR="/opt/lookupx"
SVC_USER="lookupx"

dnf install -y nginx >/tmp/nginx-install.log 2>&1 || true

id -u "$SVC_USER" >/dev/null 2>&1 || useradd --system --no-create-home --shell /sbin/nologin "$SVC_USER"

mkdir -p "$APP_DIR" "$APP_DIR/data/indexes" "$APP_DIR/data/auth"
aws s3 cp "s3://${BUCKET}/${PREFIX}/lookupx" "$APP_DIR/lookupx"
aws s3 cp "s3://${BUCKET}/${PREFIX}/env" "$APP_DIR/.env"
aws s3 cp "s3://${BUCKET}/${PREFIX}/web.tar.gz" /tmp/web.tar.gz
tar -C "$APP_DIR" -xzf /tmp/web.tar.gz
rm -f /tmp/web.tar.gz
chmod 750 "$APP_DIR/lookupx"
chmod 640 "$APP_DIR/.env"
chown -R "$SVC_USER":"$SVC_USER" "$APP_DIR"

# Serve the BCL index config when one is installed on the box; an empty
# -config starts with no configured indexes.
CONFIG_ARG='""'
if [ -f "$APP_DIR/config/lookupx.bcl" ]; then
  CONFIG_ARG="$APP_DIR/config/lookupx.bcl"
fi

cat >/etc/systemd/system/lookupx.service <<EOF
[Unit]
Description=lookupx lookup/search engine
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=${SVC_USER}
Group=${SVC_USER}
WorkingDirectory=${APP_DIR}
EnvironmentFile=${APP_DIR}/.env
ExecStart=${APP_DIR}/lookupx serve -config ${CONFIG_ARG}
Restart=on-failure
RestartSec=3
LimitNOFILE=1048576
NoNewPrivileges=true
ProtectSystem=strict
ReadWritePaths=${APP_DIR}/data
ProtectHome=true

[Install]
WantedBy=multi-user.target
EOF

# Self-signed cert for first deploy (private network only). Replace with a
# real cert (ACM Private CA / internal CA) before widening access.
mkdir -p /etc/nginx/lookupx-tls
if [ ! -f /etc/nginx/lookupx-tls/fullchain.pem ]; then
  PRIVATE_IP=$(curl -s -H "X-aws-ec2-metadata-token: $(curl -s -X PUT -H 'X-aws-ec2-metadata-token-ttl-seconds: 60' http://169.254.169.254/latest/api/token)" http://169.254.169.254/latest/meta-data/local-ipv4)
  openssl req -x509 -nodes -days 825 -newkey rsa:2048 \
    -keyout /etc/nginx/lookupx-tls/privkey.pem \
    -out /etc/nginx/lookupx-tls/fullchain.pem \
    -subj "/CN=${PRIVATE_IP}" \
    -addext "subjectAltName=IP:${PRIVATE_IP}" >/tmp/openssl.log 2>&1
fi

# Clients reach this box over VPN/jumphost with ~250ms+ RTT, so every new
# TCP+TLS connection costs ~3 round trips before the first byte. HTTP/2 lets
# the console multiplex all calls on one connection, long keepalive avoids
# re-handshaking between searches, and a TLS session cache makes reconnects
# resume instead of doing a full handshake. Upstream keepalive reuses
# connections to lookupx instead of opening one per request.
cat >/etc/nginx/conf.d/lookupx.conf <<'EOF'
upstream lookupx_backend {
    server 127.0.0.1:8089;
    keepalive 64;
}

server {
    listen 443 ssl http2;
    server_name _;

    ssl_certificate     /etc/nginx/lookupx-tls/fullchain.pem;
    ssl_certificate_key /etc/nginx/lookupx-tls/privkey.pem;
    ssl_protocols TLSv1.2 TLSv1.3;
    ssl_session_cache   shared:lookupx_tls:10m;
    ssl_session_timeout 4h;
    ssl_session_tickets on;

    keepalive_timeout 300s;
    keepalive_requests 10000;

    client_max_body_size 64m;

    location / {
        proxy_pass http://lookupx_backend;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto https;
        proxy_set_header X-Forwarded-For $remote_addr;
    }

    # Live log tail is a long-lived SSE stream: don't buffer or time it out.
    location ~ /stream$ {
        proxy_pass http://lookupx_backend;
        proxy_http_version 1.1;
        proxy_set_header Connection "";
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto https;
        proxy_set_header X-Forwarded-For $remote_addr;
        proxy_buffering off;
        proxy_read_timeout 1h;
    }
}
server {
    listen 80;
    server_name _;
    return 301 https://$host$request_uri;
}
EOF
rm -f /etc/nginx/conf.d/default.conf 2>/dev/null || true

systemctl daemon-reload
systemctl enable lookupx
# restart (not just --now) so a redeploy actually runs the new binary
systemctl restart lookupx
systemctl enable nginx
nginx -t
systemctl restart nginx

sleep 5
echo "---- lookupx systemd status ----"
systemctl --no-pager status lookupx || true
echo "---- local health check ----"
curl -sk https://127.0.0.1/health || true
echo
curl -s http://127.0.0.1:8089/health || true
echo
echo "INSTALL_OK"
