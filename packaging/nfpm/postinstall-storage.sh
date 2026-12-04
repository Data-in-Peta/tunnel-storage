#!/bin/sh
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Upgrades: a running service continues with the new version.
systemctl try-restart storage-tunnel-storage.service >/dev/null 2>&1 || true
if [ ! -f /etc/systemd/system/storage-tunnel-storage.service ]; then
  echo "storage-tunnel-storage installed in /opt/storage-tunnel/bin."
  echo "Set it up with: storage-tunnel-storage -h   (or storage -h in a new login shell)"
fi
exit 0
