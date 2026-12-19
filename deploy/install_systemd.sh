#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
UNIT_DIR="${SCRIPT_DIR}/systemd"

echo "Installing Upstox v3 systemd service & timer files to /etc/systemd/system/..."
sudo cp "${UNIT_DIR}"/upstox-*.service /etc/systemd/system/
sudo cp "${UNIT_DIR}"/upstox-*.timer /etc/systemd/system/
sudo chmod 644 /etc/systemd/system/upstox-*.service /etc/systemd/system/upstox-*.timer

sudo systemctl daemon-reload
sudo systemctl enable --now \
  upstox-auth-check.timer \
  upstox-nse-live.timer \
  upstox-nse-reconcile.timer \
  upstox-mcx-live.timer \
  upstox-mcx-reconcile.timer

echo "Installed and enabled timers:"
systemctl list-timers 'upstox-*' --no-pager
