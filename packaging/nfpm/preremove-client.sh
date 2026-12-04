#!/bin/sh
# Removal (not upgrade): stop and remove the service; config and keys stay.
case "$1" in
  remove|0) /opt/storage-tunnel/bin/client uninstall >/dev/null 2>&1 || true ;;
esac
exit 0
