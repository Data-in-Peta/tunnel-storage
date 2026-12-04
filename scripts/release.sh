#!/usr/bin/env bash
# Organization: Data in Peta
# Author: Arpana Shrivastva
# Builds a signed release into dist/release/<version>/:
#   <role>-<os>-<arch>[.exe]     binaries, plus manifest.json + manifest.sig
#                                (publish on the relay: server publish <folder>)
#   packages/*.deb, *.rpm        Linux packages (server, storage, client)
#   packages/*.msi               Windows installers (needs wixl from msitools)
#   packages/*.tar.gz, *.zip     plain archives with dependencies and examples
#
# Usage: scripts/release.sh [version] [notes]
# The version defaults to the git tag on HEAD, else the VERSION file. The
# signing key is $RELEASE_KEY (default ~/.config/storage-tunnel/release.key);
# create it once with: go run ./tools/release keygen
set -euo pipefail
cd "$(dirname "$0")/.."

VERSION="${1:-$(git describe --tags --exact-match 2>/dev/null || cat VERSION)}"
VERSION="${VERSION#v}"
NOTES="${2:-}"
KEY="${RELEASE_KEY:-${XDG_CONFIG_HOME:-$HOME/.config}/storage-tunnel/release.key}"
NFPM="github.com/goreleaser/nfpm/v2/cmd/nfpm@v2.43.0"

if [[ ! -f packaging/release.pub ]]; then
  echo "packaging/release.pub missing; create the release key first: go run ./tools/release keygen" >&2
  exit 1
fi
if [[ ! -f "$KEY" ]]; then
  echo "release key $KEY not found (set RELEASE_KEY)" >&2
  exit 1
fi

echo "Data in Peta - tunnel-storage release ${VERSION}"
VERSION="$VERSION" ./scripts/build.sh

out="dist/release/${VERSION}"
pkg="${out}/packages"
rm -rf "$out"
mkdir -p "$pkg"

for dir in dist/linux-amd64 dist/linux-arm64 dist/windows-amd64; do
  plat="${dir#dist/}"; os="${plat%-*}"; arch="${plat#*-}"
  ext=""; [[ "$os" == "windows" ]] && ext=".exe"
  for bin in server storage client; do
    [[ -f "${dir}/${bin}${ext}" ]] || continue
    cp "${dir}/${bin}${ext}" "${out}/${bin}-${os}-${arch}${ext}"
  done
done
go run ./tools/release sign -key "$KEY" -version "$VERSION" -notes "$NOTES" "$out"

# Archives: binaries, runtime dependencies, install script, example configs.
for dir in dist/linux-amd64 dist/linux-arm64 dist/windows-amd64; do
  plat="${dir#dist/}"
  stage="$(mktemp -d)"
  name="storage-tunnel-${VERSION}-${plat}"
  mkdir -p "${stage}/${name}"
  cp -r "${dir}/." "${stage}/${name}/"
  mkdir -p "${stage}/${name}/configs"
  cp configs/*.example.yaml "${stage}/${name}/configs/"
  cp README.md LICENSE NOTICE "${stage}/${name}/"
  if [[ "$plat" == windows-* ]]; then
    (cd "$stage" && zip -qr - "$name") > "${pkg}/${name}.zip"
  else
    tar -C "$stage" -czf "${pkg}/${name}.tar.gz" "$name"
  fi
  rm -rf "$stage"
done

# Linux packages.
for arch in amd64 arm64; do
  for role in server storage client; do
    spec="$(mktemp --suffix=.yaml)"
    sed -e "s|\${PKG_ARCH}|${arch}|g" -e "s|\${PKG_VERSION}|${VERSION}|g" -e "s|\${BIN_DIR}|dist/linux-${arch}|g" \
      "packaging/nfpm/${role}.yaml" > "$spec"
    for fmt in deb rpm; do
      go run "$NFPM" package -f "$spec" -p "$fmt" -t "$pkg/" >/dev/null
    done
    rm -f "$spec"
  done
done

# Windows installers.
if command -v wixl >/dev/null; then
  for role in storage client; do
    case "$role" in
      client)  code=5E650A98-0998-45D4-A4C4-BFB069A8B80E ;;
      storage) code=31FFB643-DF67-4BC1-A7BE-B5391A98B8E1 ;;
    esac
    wixl -a x64 -D Role="$role" -D Version="${VERSION%%-*}" -D Bin=dist/windows-amd64 -D UpgradeCode="$code" \
      -o "${pkg}/storage-tunnel-${role}-${VERSION}-x64.msi" packaging/windows/storage-tunnel.wxs
  done
else
  echo "note: wixl not installed (apt install wixl); skipping the Windows .msi installers" >&2
fi

echo
echo "Data in Peta - release ${VERSION} in ${out}:"
ls -1 "$out" "$pkg" | sed 's/^/  /'
echo
echo "Offer it to the agents: copy ${out} to the server, then: server publish <folder>"
