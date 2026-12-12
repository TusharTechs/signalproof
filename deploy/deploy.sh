#!/usr/bin/env bash
# Deploy to a Linux arm64 host over SSH: the engine as a systemd service,
# Caddy in front for automatic HTTPS.
#   deploy/deploy.sh <host-ip> [ssh-key]
# Needs .env with TWELVEDATA_API_KEY next to this repo's root.
set -euo pipefail
HOST=${1:?usage: deploy.sh <host-ip> [ssh-key]}
KEY=${2:-$HOME/.ssh/signalproof.pem}
DOMAIN=${DOMAIN:-${HOST//./-}.sslip.io}
SSH="ssh -i $KEY -o StrictHostKeyChecking=accept-new ec2-user@$HOST"
cd "$(dirname "$0")/.."

GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /tmp/signalproof-linux-arm64 .
scp -i "$KEY" -q /tmp/signalproof-linux-arm64 deploy/signalproof.service .env "ec2-user@$HOST:/tmp/"

$SSH sudo bash -s "$DOMAIN" <<'REMOTE'
set -euo pipefail
DOMAIN=$1
id signalproof >/dev/null 2>&1 || useradd --system --home /var/lib/signalproof signalproof
install -d -o signalproof -m 750 /var/lib/signalproof
install -m 600 /tmp/.env /etc/signalproof.env && rm -f /tmp/.env
install -m 755 /tmp/signalproof-linux-arm64 /usr/local/bin/signalproof
install -m 644 /tmp/signalproof.service /etc/systemd/system/signalproof.service
if ! command -v caddy >/dev/null; then
  curl -fsSL "https://caddyserver.com/api/download?os=linux&arch=arm64" -o /usr/local/bin/caddy
  chmod 755 /usr/local/bin/caddy
fi
mkdir -p /etc/caddy
printf '%s {\n\tencode gzip\n\treverse_proxy 127.0.0.1:8080\n}\n' "$DOMAIN" > /etc/caddy/Caddyfile
cat > /etc/systemd/system/caddy.service <<'UNIT'
[Unit]
Description=Caddy
After=network-online.target
[Service]
ExecStart=/usr/local/bin/caddy run --config /etc/caddy/Caddyfile
Environment=XDG_DATA_HOME=/var/lib/caddy XDG_CONFIG_HOME=/var/lib/caddy
Restart=always
AmbientCapabilities=CAP_NET_BIND_SERVICE
[Install]
WantedBy=multi-user.target
UNIT
systemctl daemon-reload
systemctl enable --now caddy signalproof
systemctl restart signalproof caddy
REMOTE
echo "deployed: https://$DOMAIN"
