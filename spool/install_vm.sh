#!/bin/bash
# install_vm.sh — Install the VM-side spool components
#
# Run on the Hetzner VM as root:
#   cd /home/cryptofeed/spool && bash install_vm.sh

set -euo pipefail

SPOOL_DIR="/home/cryptofeed/spool"
SYSTEMD_DIR="/etc/systemd/system"
DATA_DIR="/mnt/market_data"

echo "=== Installing VM-side spool services ==="

# 1. Create spool state directory
mkdir -p "${DATA_DIR}/.spool"
echo "✓ Created ${DATA_DIR}/.spool/"

# 2. Initialize the database
/home/cryptofeed/.venv/bin/python3 "${SPOOL_DIR}/spool_scan.py" --data-dir "${DATA_DIR}" --once
echo "✓ Database initialized and initial scan complete"

# 3. Install systemd units
cp "${SPOOL_DIR}/systemd/spool-scan.service" "${SYSTEMD_DIR}/"
cp "${SPOOL_DIR}/systemd/spool-scan.timer"   "${SYSTEMD_DIR}/"
cp "${SPOOL_DIR}/systemd/spool-cleanup.service" "${SYSTEMD_DIR}/"
cp "${SPOOL_DIR}/systemd/spool-cleanup.timer"   "${SYSTEMD_DIR}/"
echo "✓ Systemd units installed"

# 4. Reload and enable timers
systemctl daemon-reload
systemctl enable --now spool-scan.timer
systemctl enable --now spool-cleanup.timer
echo "✓ Timers enabled and started"

# 5. Verify
echo ""
echo "=== Status ==="
systemctl status spool-scan.timer --no-pager || true
echo ""
systemctl status spool-cleanup.timer --no-pager || true
echo ""

# 6. Show queue stats
/home/cryptofeed/.venv/bin/python3 "${SPOOL_DIR}/spool_serve.py" --data-dir "${DATA_DIR}" stats

echo ""
echo "=== VM-side installation complete ==="
echo ""
echo "Next: set up the local server drain client."
echo "See README.md for local server setup instructions."
