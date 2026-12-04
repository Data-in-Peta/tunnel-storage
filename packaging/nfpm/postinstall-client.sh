#!/bin/sh
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Upgrades: a running service continues with the new version.
systemctl try-restart storage-tunnel-client.service >/dev/null 2>&1 || true
if [ ! -f /etc/systemd/system/storage-tunnel-client.service ]; then
  echo "storage-tunnel-client installed in /opt/storage-tunnel/bin."
  echo "Set it up with: storage-tunnel-client -h   (or client -h in a new login shell)"
fi
exit 0
