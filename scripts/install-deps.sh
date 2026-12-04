#!/bin/sh
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Installs FUSE 3, needed by "client" to show storages as drives, from the
# packages next to this script (no internet needed). Run as root.
set -e
cd "$(dirname "$0")"

if command -v fusermount3 >/dev/null 2>&1; then
  echo "FUSE 3 is already installed ($(fusermount3 --version 2>&1 | head -n1))."
  exit 0
fi
if [ "$(id -u)" -ne 0 ]; then
  echo "Run as root: sudo $0" >&2
  exit 1
fi

. /etc/os-release
codename="${VERSION_CODENAME:-}"
if [ ! -d "deps/$codename" ]; then
  if command -v apt-get >/dev/null 2>&1; then
    echo "No bundled packages for ${PRETTY_NAME:-this system}; installing from the package repository."
    apt-get install -y fuse3
  elif command -v dnf >/dev/null 2>&1; then
    dnf install -y fuse3
  elif command -v yum >/dev/null 2>&1; then
    yum install -y fuse3
  else
    echo "Install the fuse3 package with your package manager." >&2
    exit 1
  fi
  exit 0
fi

echo "Installing FUSE 3 for ${PRETTY_NAME} from deps/$codename ..."
dpkg -i deps/"$codename"/*.deb
echo "Done: $(fusermount3 --version 2>&1 | head -n1)"
