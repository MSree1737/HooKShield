#!/usr/bin/env bash
# One-time VM bootstrap for HookShield (Ubuntu 22.04 / 24.04 LTS). Run as root:
#
#   curl -fsSLo setup.sh https://raw.githubusercontent.com/<owner>/<repo>/main/deploy/vm/setup.sh
#   sudo DEPLOY_USER=deploy DEPLOY_PUBKEY="ssh-ed25519 AAAA... you@laptop" bash setup.sh
#
# Idempotent: safe to re-run. What it does:
#   - creates a non-root deploy user (docker group, your SSH key), /opt/hookshield owned by it
#   - SSH: keys only, no root login, no passwords (drop-in config, validated before reload)
#   - ufw: deny incoming except 22/tcp, 80/tcp, 443/tcp, 443/udp
#     (Docker-published ports bypass ufw; the compose file publishes only Caddy's 80/443)
#   - fail2ban for sshd, unattended security upgrades
#   - Docker Engine + compose plugin from Docker's apt repo, log rotation defaults
#   - 2 GB swap (safety net for an 8 GB box), vm.swappiness=10
#   - nightly backup timer (systemd) that runs deploy/backup/backup.sh at 02:30 UTC
set -euo pipefail
[ "$(id -u)" = 0 ] || { echo "run as root" >&2; exit 1; }
DEPLOY_USER="${DEPLOY_USER:-deploy}"
DEPLOY_PUBKEY="${DEPLOY_PUBKEY:?set DEPLOY_PUBKEY to your SSH public key}"
DEPLOY_DIR=/opt/hookshield
export DEBIAN_FRONTEND=noninteractive

echo "== packages"
apt-get update -q
apt-get install -y -q ca-certificates curl gnupg ufw fail2ban unattended-upgrades rsync jq

echo "== docker"
if ! command -v docker >/dev/null; then
  install -m 0755 -d /etc/apt/keyrings
  curl -fsSL https://download.docker.com/linux/ubuntu/gpg -o /etc/apt/keyrings/docker.asc
  chmod a+r /etc/apt/keyrings/docker.asc
  # shellcheck disable=SC1091
  . /etc/os-release
  echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/ubuntu ${VERSION_CODENAME} stable" \
    > /etc/apt/sources.list.d/docker.list
  apt-get update -q
  apt-get install -y -q docker-ce docker-ce-cli containerd.io docker-buildx-plugin docker-compose-plugin
fi
install -d /etc/docker
if [ ! -f /etc/docker/daemon.json ]; then
  cat > /etc/docker/daemon.json <<'JSON'
{
  "log-driver": "json-file",
  "log-opts": { "max-size": "10m", "max-file": "5" },
  "live-restore": true
}
JSON
  systemctl restart docker
fi
systemctl enable --now docker

echo "== deploy user"
id "$DEPLOY_USER" >/dev/null 2>&1 || adduser --disabled-password --gecos "" "$DEPLOY_USER"
usermod -aG docker "$DEPLOY_USER"
install -d -m 700 -o "$DEPLOY_USER" -g "$DEPLOY_USER" "/home/$DEPLOY_USER/.ssh"
AUTH="/home/$DEPLOY_USER/.ssh/authorized_keys"
touch "$AUTH"; grep -qxF "$DEPLOY_PUBKEY" "$AUTH" || echo "$DEPLOY_PUBKEY" >> "$AUTH"
chown "$DEPLOY_USER:$DEPLOY_USER" "$AUTH"; chmod 600 "$AUTH"
install -d -m 750 -o "$DEPLOY_USER" -g "$DEPLOY_USER" "$DEPLOY_DIR"

echo "== ssh hardening"
cat > /etc/ssh/sshd_config.d/10-hookshield.conf <<'CONF'
PasswordAuthentication no
KbdInteractiveAuthentication no
PermitRootLogin no
PubkeyAuthentication yes
MaxAuthTries 3
LoginGraceTime 30
X11Forwarding no
CONF
sshd -t   # refuse to reload a broken config (would lock you out)
systemctl reload ssh 2>/dev/null || systemctl reload sshd

echo "== firewall"
ufw default deny incoming
ufw default allow outgoing
ufw allow 22/tcp
ufw allow 80/tcp
ufw allow 443/tcp
ufw allow 443/udp
ufw --force enable

echo "== fail2ban"
cat > /etc/fail2ban/jail.d/sshd.local <<'CONF'
[sshd]
enabled = true
backend = systemd
maxretry = 5
findtime = 10m
bantime = 1h
CONF
systemctl enable --now fail2ban
systemctl restart fail2ban

echo "== unattended security upgrades"
cat > /etc/apt/apt.conf.d/20auto-upgrades <<'CONF'
APT::Periodic::Update-Package-Lists "1";
APT::Periodic::Unattended-Upgrade "1";
APT::Periodic::AutocleanInterval "7";
CONF
# Security updates only; reboot (if a kernel update needs it) at 03:30 UTC.
sed -i 's#^//\?\s*Unattended-Upgrade::Automatic-Reboot .*#Unattended-Upgrade::Automatic-Reboot "true";#' /etc/apt/apt.conf.d/50unattended-upgrades
grep -q 'Automatic-Reboot-Time' /etc/apt/apt.conf.d/50unattended-upgrades \
  || echo 'Unattended-Upgrade::Automatic-Reboot-Time "03:30";' >> /etc/apt/apt.conf.d/50unattended-upgrades

echo "== swap"
if ! swapon --show | grep -q /swapfile; then
  fallocate -l 2G /swapfile && chmod 600 /swapfile && mkswap /swapfile && swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' >> /etc/fstab
fi
echo 'vm.swappiness=10' > /etc/sysctl.d/90-hookshield.conf && sysctl -q --system

echo "== nightly backup timer"
cat > /etc/systemd/system/hookshield-backup.service <<UNIT
[Unit]
Description=HookShield nightly backup
After=docker.service
[Service]
Type=oneshot
User=$DEPLOY_USER
WorkingDirectory=$DEPLOY_DIR
ExecStart=$DEPLOY_DIR/deploy/backup/backup.sh
UNIT
cat > /etc/systemd/system/hookshield-backup.timer <<'UNIT'
[Unit]
Description=Run HookShield backup nightly
[Timer]
OnCalendar=*-*-* 02:30:00 UTC
Persistent=true
RandomizedDelaySec=10m
[Install]
WantedBy=timers.target
UNIT
systemctl daemon-reload
systemctl enable hookshield-backup.timer
# Started only once .env exists (first deploy); see DEPLOY.md.

echo
echo "Done. Next: as $DEPLOY_USER, put .env in $DEPLOY_DIR (chmod 600), then run the first deploy."
echo "Check: ufw status verbose; fail2ban-client status sshd; docker info; systemctl list-timers hookshield-backup.timer"
