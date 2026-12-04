#!/bin/sh
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Upgrades: a running service continues with the new version.
systemctl try-restart storage-tunnel-server.service >/dev/null 2>&1 || true
if [ ! -f /etc/systemd/system/storage-tunnel-server.service ]; then
  echo "storage-tunnel-server installed in /opt/storage-tunnel/bin."
  echo "Set it up with: storage-tunnel-server -h   (or server -h in a new login shell)"
fi
exit 0
