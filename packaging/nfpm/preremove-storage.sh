#!/bin/sh
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Removal (not upgrade): stop and remove the service; config and keys stay.
case "$1" in
  remove|0) /opt/storage-tunnel/bin/storage uninstall >/dev/null 2>&1 || true ;;
esac
exit 0
